#!/usr/bin/env python3
"""Hyperliquid -> online trading journal (Firestore) auto-sync.

Fetches the main account's fills + funding from the Hyperliquid info API
(via curl — urllib truncates responses on this API), groups fills into
position lifecycles, computes journal rows in exactly the format
build_payload.py produces, and reconciles them against the LIVE Firestore
doc (journals/main_journal).

Default mode is DRY-RUN: prints a diff report, writes nothing.
`--apply` (do not run without Lee's go-ahead) PATCHes monthsData only:
numeric fields + hlKey on matched rows, appends new rows, and never
touches customCharts / notes / checklist / cashFlows /
globalInitialCapital of existing rows.

Row conventions (mirroring build_payload.py + the 2026-12-06 funding fix):
- date      = CT (America/Chicago) date of the closing fill
- ent       = [weighted-avg open price (8dp), 0]; entQty = [qty, 0]
- exit legs = closes at the final close timestamp form leg 2, all earlier
              closes form leg 1; a single-batch close is leg 1 only,
              exit = [px, 0], exitQty = [qty, 0]
- fees      = round(sum(fill fees) - sum(funding usdc delta for the coin
              inside [open, close]), 4)   # funding PAID (negative delta)
              raises fees; funding RECEIVED lowers them
- lev       = LEV_OVERRIDE (verified per-coin table) else min(10, HL maxLev)
- hlKey     = "<COIN>|<openTimeMs>" stable identity for a lifecycle
"""
import argparse, json, subprocess, sys
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

CT = ZoneInfo("America/Chicago")
ADDR = "0x081172E745932A84DEb4b1B2C2eb319E43E4ea09"
API = "https://api.hyperliquid.xyz/info"
FS_URL = ("https://firestore.googleapis.com/v1/projects/my-trading-journal-f6539"
          "/databases/(default)/documents/journals/main_journal")
JOURNAL_START_MS = int(datetime(2026, 11, 19, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
# The one pre-journal trade: APT long opened 2026-11-19 15:53Z, closed
# 2026-11-20 01:46Z. globalInitialCapital (46.8318) is the balance AFTER
# it closed, so the lifecycle is excluded from the journal.
PRE_JOURNAL = {"coin": "APT", "open_before_ms": int(
    datetime(2026, 11, 20, 2, 0, tzinfo=timezone.utc).timestamp() * 1000)}

# Verified per-coin leverage (build_payload.py's table + BIGTIME, whose
# HL max leverage is 3). Fallback for unlisted coins: min(10, HL meta max).
LEV_OVERRIDE = {"AR": 5, "AVNT": 5, "BIGTIME": 3, "BOME": 3, "BRETT": 3,
                "CASHCAT": 3, "CC": 3, "DASH": 5, "DOT": 10, "ENS": 5,
                "ETHFI": 5, "FOGO": 3, "GMX": 3, "HYPE": 10, "INJ": 5,
                "IOTA": 3, "KAITO": 5, "KAS": 3, "LTC": 10, "MET": 3,
                "MINA": 3, "MNT": 5, "NIL": 3, "OP": 5, "PYTH": 5, "REZ": 3,
                "RUNE": 5, "S": 5, "SKY": 3, "SOL": 10, "SPX": 5, "SUSHI": 3,
                "UNI": 10, "VIRTUAL": 5, "VVV": 3, "WLD": 10, "XMR": 5,
                "ZEC": 10}

EPS = 1e-9

# ---------------------------------------------------------------- HL API
def hl_post(payload):
    out = subprocess.run(
        ["curl", "-s", "-X", "POST", API, "-H", "Content-Type: application/json",
         "-d", json.dumps(payload)], capture_output=True, text=True, timeout=120)
    if out.returncode != 0:
        raise RuntimeError(f"curl failed: {out.stderr[:200]}")
    return json.loads(out.stdout)

def fetch_paged(req_type, start_ms):
    """Page a by-time endpoint forward past its per-response cap."""
    rows, seen, cursor = [], set(), start_ms
    while True:
        batch = hl_post({"type": req_type, "user": ADDR, "startTime": cursor})
        if not batch:
            break
        new = []
        for r in batch:
            # Full-record key: funding entries for several coins can share
            # one (time, hash) pair, so a narrower key silently drops rows.
            key = r.get("tid") or json.dumps(r, sort_keys=True)
            if key not in seen:
                seen.add(key)
                new.append(r)
        rows.extend(new)
        last_t = max(r["time"] for r in batch)
        if len(batch) < 500 or not new:   # well under the 2000 cap => done
            break
        cursor = last_t
    rows.sort(key=lambda r: r["time"])
    return rows

def fetch_meta_maxlev():
    try:
        meta = hl_post({"type": "meta"})
        return {a["name"]: a["maxLeverage"] for a in meta["universe"]}
    except Exception:
        return {}

def spot_usdc_balance():
    import time
    for _ in range(6):  # HL occasionally answers null/empty under load
        st = hl_post({"type": "spotClearinghouseState", "user": ADDR})
        for b in (st or {}).get("balances", []):
            if b["coin"] == "USDC":
                return float(b["total"])
        time.sleep(2)
    return None  # unavailable — caller must skip the identity check, never treat as $0

# ------------------------------------------------------------- lifecycles
def group_lifecycles(fills):
    """Position 0 -> nonzero -> 0 per coin, using startPosition + signed sz."""
    by_coin = {}
    for f in fills:
        by_coin.setdefault(f["coin"], []).append(f)
    lifecycles, open_lcs = [], []
    for coin, fs in by_coin.items():
        fs.sort(key=lambda f: f["time"])
        cur = None
        for f in fs:
            start = float(f["startPosition"])
            signed = float(f["sz"]) if f["side"] == "B" else -float(f["sz"])
            end = start + signed
            if cur is None:
                if abs(start) < EPS and abs(end) > EPS:
                    cur = {"coin": coin, "fills": [f]}
                elif abs(start) > EPS:
                    # first seen fill is mid-position (shouldn't happen in-era)
                    cur = {"coin": coin, "fills": [f]}
            else:
                cur["fills"].append(f)
            if cur is not None and abs(end) < EPS:
                lifecycles.append(cur)
                cur = None
        if cur is not None:
            open_lcs.append(cur)
    lifecycles.sort(key=lambda lc: lc["fills"][0]["time"])
    return lifecycles, open_lcs

def wavg(fills):
    q = sum(float(f["sz"]) for f in fills)
    if q == 0:
        return 0.0, 0.0
    return sum(float(f["px"]) * float(f["sz"]) for f in fills) / q, q

def lifecycle_row(lc, funding_by_coin, maxlev):
    fills = sorted(lc["fills"], key=lambda f: f["time"])
    opens = [f for f in fills if f["dir"].startswith("Open")]
    closes = [f for f in fills if f["dir"].startswith("Close")]
    if not opens or not closes:
        return None
    coin = lc["coin"]
    open_ms, close_ms = fills[0]["time"], fills[-1]["time"]
    ent_px, ent_q = wavg(opens)
    last_t = closes[-1]["time"]
    leg2 = [f for f in closes if f["time"] == last_t]
    leg1 = [f for f in closes if f["time"] != last_t]
    if not leg1:
        leg1, leg2 = leg2, []
    x1_px, x1_q = wavg(leg1) if leg1 else (0.0, 0.0)
    x2_px, x2_q = wavg(leg2) if leg2 else (0.0, 0.0)
    fill_fees = sum(float(f["fee"]) for f in fills)
    funding = sum(float(d["usdc"]) for t, d in funding_by_coin.get(coin, [])
                  if open_ms <= t <= close_ms)
    fees = round(fill_fees - funding, 4)
    closed_pnl = sum(float(f["closedPnl"]) for f in fills)
    close_date = datetime.fromtimestamp(close_ms / 1000, CT).strftime("%Y-%m-%d")
    lev = LEV_OVERRIDE.get(coin) or (min(10, maxlev[coin]) if coin in maxlev else 10)
    row = {
        "date": close_date,
        "pair": f"{coin}/USDC",
        "dir": "Long" if opens[0]["dir"] == "Open Long" else "Short",
        "lev": lev,
        "ent": [round(ent_px, 8), 0],
        "entQty": [ent_q, 0],
        "exit": [round(x1_px, 8), round(x2_px, 8)],
        "exitQty": [x1_q, x2_q],
        "fees": fees,
        "checklist": {},
        "customCharts": [],
        "notes": "",
        "hlKey": f"{coin}|{open_ms}",
    }
    return {"row": row, "coin": coin, "open_ms": open_ms, "close_ms": close_ms,
            "closed_pnl": closed_pnl, "net": round(closed_pnl - fees, 4),
            "funding": funding, "fill_fees": fill_fees}

# -------------------------------------------------------------- Firestore
def fs_decode(v):
    if "stringValue" in v: return v["stringValue"]
    if "integerValue" in v: return int(v["integerValue"])
    if "doubleValue" in v: return float(v["doubleValue"])
    if "booleanValue" in v: return v["booleanValue"]
    if "nullValue" in v: return None
    if "arrayValue" in v: return [fs_decode(x) for x in v["arrayValue"].get("values", [])]
    if "mapValue" in v: return {k: fs_decode(x) for k, x in v["mapValue"].get("fields", {}).items()}
    return None

def fs_encode(v):
    if isinstance(v, str): return {"stringValue": v}
    if isinstance(v, bool): return {"booleanValue": v}
    if isinstance(v, int): return {"integerValue": str(v)}
    if isinstance(v, float): return {"doubleValue": v}
    if v is None: return {"nullValue": None}
    if isinstance(v, list): return {"arrayValue": {"values": [fs_encode(x) for x in v]}}
    if isinstance(v, dict): return {"mapValue": {"fields": {k: fs_encode(x) for k, x in v.items()}}}
    raise TypeError(type(v))

def fs_get():
    out = subprocess.run(["curl", "-s", FS_URL], capture_output=True, text=True, timeout=60)
    doc = json.loads(out.stdout)
    return {k: fs_decode(v) for k, v in doc["fields"].items()}, doc.get("updateTime")

# ------------------------------------------------------------------ diff
NUM_FIELDS = ["date", "pair", "dir", "lev", "ent", "entQty", "exit", "exitQty", "fees"]

def full_key(row):
    return (row["date"], row["pair"], round(float(row["ent"][0]), 8), float(row["entQty"][0]))

def row_net(row):
    """Net PnL on the journal's own basis: row prices x quantities - fees."""
    sign = 1 if row["dir"] == "Long" else -1
    gross = sign * ((float(row["exit"][0]) - float(row["ent"][0])) * float(row["exitQty"][0])
                    + (float(row["exit"][1]) - float(row["ent"][0])) * float(row["exitQty"][1]))
    return gross - float(row["fees"])

def field_diffs(live, comp):
    diffs = []
    for f in NUM_FIELDS:
        lv, cv = live.get(f), comp.get(f)
        if isinstance(cv, list):
            if len(lv or []) != len(cv) or any(abs(float(a) - float(b)) > 1e-6 for a, b in zip(lv, cv)):
                diffs.append((f, lv, cv))
        elif f == "fees":
            if abs(float(lv) - float(cv)) > 0.005:
                diffs.append((f, lv, cv))
        elif lv != cv:
            diffs.append((f, lv, cv))
    return diffs

def compute_rows():
    fills = fetch_paged("userFillsByTime", JOURNAL_START_MS)
    funding_raw = fetch_paged("userFunding", JOURNAL_START_MS)
    funding_by_coin = {}
    for r in funding_raw:
        d = r["delta"]
        if d.get("type") == "funding":
            funding_by_coin.setdefault(d["coin"], []).append((r["time"], d))
    maxlev = fetch_meta_maxlev()

    lifecycles, open_lcs = group_lifecycles(fills)
    excluded, computed = [], []
    for lc in lifecycles:
        first = lc["fills"][0]
        if lc["coin"] == PRE_JOURNAL["coin"] and first["time"] < PRE_JOURNAL["open_before_ms"]:
            excluded.append(lc)
            continue
        cr = lifecycle_row(lc, funding_by_coin, maxlev)
        if cr:
            computed.append(cr)
    return fills, funding_raw, computed, excluded, open_lcs, lifecycles


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="PATCH Firestore (default: dry-run)")
    args = ap.parse_args()

    fills, funding_raw, computed, excluded, open_lcs, lifecycles = compute_rows()

    if args.apply:
        import time as _time
        def _sig(rows):
            return json.dumps([c["row"] for c in rows], sort_keys=True)
        base_sig = _sig(computed)
        verified = False
        for attempt in range(3):
            _time.sleep(2)
            _, _, computed2, _, _, _ = compute_rows()
            if _sig(computed2) == base_sig:
                verified = True
                break
        if not verified:
            print("FETCH_INCONSISTENT: repeated fetches disagree — refusing to write. No changes made.")
            sys.exit(2)

    live, update_time = fs_get()
    live_rows = [t for m in live["monthsData"] for t in m["trades"]]

    live_by_key = {}
    for r in live_rows:
        live_by_key.setdefault(full_key(r), []).append(r)
    used, matched, diff_report, new_rows = set(), 0, [], []
    for cr in computed:
        k = full_key(cr["row"])
        cands = [r for r in live_by_key.get(k, []) if id(r) not in used]
        if not cands:
            new_rows.append(cr)
            continue
        r = cands[0]
        used.add(id(r))
        d = field_diffs(r, cr["row"])
        if d:
            diff_report.append((cr, r, d))
        else:
            matched += 1
    orphans = [r for r in live_rows if id(r) not in used]

    # identity check: initial + cash flows + sum(row net) vs live spot USDC.
    # Net is computed on the JOURNAL's basis — from the rows' own rounded
    # ent/exit prices — because that is what the app displays and what the
    # 2026-12-06 reconciliation tied to the balance (+6.6031). HL's raw
    # closedPnl sum runs ~+0.01 higher over these 52 rows because the rows
    # store 8dp-rounded weighted prices (worst on tiny-priced REZ).
    cf_total = 0.0
    for items in (live.get("cashFlows") or {}).values():
        for it in items:
            cf_total += float(it["amount"]) if it.get("type") == "deposit" else -float(it["amount"])
    net_sum = sum(row_net(r) for r in live_rows) + sum(row_net(cr["row"]) for cr in new_rows)
    identity = float(live["globalInitialCapital"]) + cf_total + net_sum
    spot = spot_usdc_balance()

    rez_live = [r for r in live_rows if r["pair"] == "REZ/USDC" and r["date"] == "2026-11-22"]
    rez_comp = [cr for cr in computed if cr["row"]["pair"] == "REZ/USDC"
                and cr["row"]["date"] == "2026-11-22"]
    rez_ok = (len(rez_live) == 2 and len(rez_comp) == 2
              and all(any(full_key(cr["row"]) == full_key(r) for cr in rez_comp) for r in rez_live)
              and len({full_key(r) for r in rez_live}) == 2)

    print(f"=== HL -> journal sync {'APPLY' if args.apply else 'DRY-RUN'} ===")
    print(f"fills fetched: {len(fills)} | funding entries: {len(funding_raw)}")
    print(f"lifecycles closed: {len(lifecycles)} | excluded pre-journal: {len(excluded)}"
          f" | still open (skipped): {len(open_lcs)}")
    for lc in excluded:
        f0 = lc["fills"][0]
        print(f"  excluded: {lc['coin']} opened {datetime.fromtimestamp(f0['time']/1000, timezone.utc)} "
              f"({len(lc['fills'])} fills)")
    for lc in open_lcs:
        print(f"  open lifecycle skipped: {lc['coin']} ({len(lc['fills'])} fills)")
    print(f"live doc updateTime: {update_time} | live rows: {len(live_rows)}")
    print(f"(a) rows matching exactly: {matched}")
    print(f"(b) rows with numeric diffs: {len(diff_report)}")
    for cr, r, d in diff_report:
        print(f"  {cr['row']['date']} {cr['row']['pair']} hlKey={cr['row']['hlKey']}")
        for f, lv, cv in d:
            print(f"    {f}: live={lv} computed={cv}")
    print(f"(c) lifecycles with no matching row (would create): {len(new_rows)}")
    for cr in new_rows:
        print(f"  {cr['row']['date']} {cr['row']['pair']} {cr['row']['dir']} ent={cr['row']['ent'][0]}"
              f" qty={cr['row']['entQty'][0]} fees={cr['row']['fees']} hlKey={cr['row']['hlKey']}")
    print(f"(d) live rows with no matching lifecycle (orphans): {len(orphans)}")
    for r in orphans:
        print(f"  {r['date']} {r['pair']} ent={r['ent']} entQty={r['entQty']} fees={r['fees']}")
    if spot is None:
        print(f"(e) identity: initial {live['globalInitialCapital']} + cashFlows {cf_total:+.4f}"
              f" + sum(row net) {net_sum:+.4f} = {identity:.4f}  vs  HL spot UNAVAILABLE (fetch flaked) — check skipped")
    else:
        print(f"(e) identity: initial {live['globalInitialCapital']} + cashFlows {cf_total:+.4f}"
              f" + sum(row net) {net_sum:+.4f} = {identity:.4f}  vs  HL spot USDC {spot:.6f}"
              f"  (delta {identity - spot:+.4f})")
    print(f"(f) REZ 2026-11-22 double-row check: {'OK — both rows matched distinctly' if rez_ok else 'FAILED'}"
          f" (live={len(rez_live)}, computed={len(rez_comp)})")

    if not args.apply:
        print("DRY-RUN only — nothing written to Firestore.")
        return

    # ---------------- APPLY (not exercised in dry-run) ----------------
    by_key = {}
    for cr in computed:
        by_key.setdefault(full_key(cr["row"]), []).append(cr)
    used2 = set()
    months = live["monthsData"]
    for m in months:
        for r in m["trades"]:
            cands = [cr for cr in by_key.get(full_key(r), []) if id(cr) not in used2]
            if cands:
                cr = cands[0]
                used2.add(id(cr))
                for f in NUM_FIELDS:
                    r[f] = cr["row"][f]
                r["hlKey"] = cr["row"]["hlKey"]
    leftover = [cr for cr in computed if id(cr) not in used2]
    for cr in leftover:
        row = dict(cr["row"])
        month = row["date"][:7]
        tgt = next((m for m in months if m["name"] == month), None)
        if tgt is None:
            tgt = {"name": month, "trades": []}
            months.append(tgt)
        tgt["trades"].append(row)
    for m in months:
        m["trades"].sort(key=lambda r: r["date"])
    months.sort(key=lambda m: m["name"], reverse=True)
    body = {"fields": {"monthsData": fs_encode(months)}}
    import tempfile, os
    fd, tmp_path = tempfile.mkstemp(suffix=".json")
    with os.fdopen(fd, "w") as fh:
        json.dump(body, fh)
    try:
        out = subprocess.run(
            ["curl", "-s", "-X", "PATCH", FS_URL + "?updateMask.fieldPaths=monthsData",
             "-H", "Content-Type: application/json", "-d", "@" + tmp_path],
            capture_output=True, text=True, timeout=60)
    finally:
        os.unlink(tmp_path)
    resp = json.loads(out.stdout)
    if "error" in resp:
        print("PATCH FAILED:", json.dumps(resp["error"])[:300])
        sys.exit(1)
    verify, _ = fs_get()
    n = sum(len(m["trades"]) for m in verify["monthsData"])
    print(f"APPLIED. Live doc now has {n} rows; updateTime={resp.get('updateTime')}")

if __name__ == "__main__":
    main()
