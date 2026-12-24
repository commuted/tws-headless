#!/usr/bin/env python3
"""
gap_up_intraday.py — the SPY gap-up lead from open_edge_scan.py, made tradable.

The daily test read the gap off the opening print and filled at that same
print. Here the decision uses only PREMARKET prices (last bar ending by the
decision time) and the entry is a later bar's open; exit is the official close.

Bars: --source ib      SPY/QQQ "5 mins" TRADES use_rth=0 from the BarStore
      --source yahoo   {SPY,QQQ}_{5m,1h}.json chart files (--bars 5m|1h)
Prior and exit closes come from the daily files in --daily-dir (see
gap_to_equity.py), so early closes need no special case.

    python3 gap_up_intraday.py --daily-dir DIR --source ib
    python3 gap_up_intraday.py --daily-dir DIR --source yahoo --intraday-dir DIR2 --bars 1h
"""
import argparse, json, math, sqlite3, statistics as st, tempfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
import no_hold_days
from gap_layer import tstat
from gap_to_equity import ET, load_daily

COST = 1.5
hm = lambda s: int(s[:2]) * 60 + int(s[3:])


def load_ib(db, sym):
    out = defaultdict(dict)
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    for ts, o, c, v in con.execute("""select bar_dt_utc, open, close, volume from bars where symbol=?
            and bar_size='5 mins' and what_to_show='TRADES' and use_rth=0 order by bar_dt_utc""", (sym,)):
        t = datetime.fromisoformat(ts).replace(tzinfo=timezone.utc).astimezone(ET)
        if v >= 0:
            out[t.date()][t.hour * 60 + t.minute] = (o, c)
    return out


def load_yahoo(folder, sym, bars):
    r = json.loads((Path(folder) / f"{sym}_{bars}.json").read_text())["chart"]["result"][0]
    q, out = r["indicators"]["quote"][0], defaultdict(dict)
    for x, o, c in zip(r["timestamp"], q["open"], q["close"]):
        t = datetime.fromtimestamp(x, ET)
        if o and c:
            out[t.date()][t.hour * 60 + t.minute] = (o, c)
    return out


def last_before(day, minute, width):
    """close of the last premarket bar that has fully ended by `minute`"""
    ends = [m for m in day if m >= 240 and min(m + width, 570 if m < 570 else 10**6) <= minute]
    return day[max(ends)][1] if ends else None


def row(label, xs):
    if len(xs) < 5:
        print(f"  {label:<46}{len(xs):>5}   too few"); return
    net = [x - COST for x in xs]; m = st.mean(net); se = st.stdev(net) / math.sqrt(len(net))
    half = len(net) // 2
    print(f"  {label:<46}{len(xs):>5} {m:>7.1f} {tstat(net)[0]:>6.2f}  [{m-1.96*se:>6.1f},{m+1.96*se:>6.1f}]"
          f" {100*sum(x>0 for x in net)/len(net):>5.0f}% {st.mean(net[:half]):>7.1f} {st.mean(net[half:]):>7.1f}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--daily-dir", required=True)
    ap.add_argument("--source", choices=("ib", "yahoo"), default="ib")
    ap.add_argument("--intraday-dir"); ap.add_argument("--bars", choices=("5m", "1h"), default="5m")
    ap.add_argument("--db", default=str(Path(__file__).resolve().parents[3] / "historical" / "bars.db"))
    ap.add_argument("--intraday-db", help="separate BarStore-schema DB for SPY/QQQ (default: --db)")
    a = ap.parse_args()
    width = 60 if a.source == "yahoo" and a.bars == "1h" else 5
    entries = ["09:30", "10:30"] if width == 60 else ["09:30", "09:35", "09:45", "10:00", "10:30"]
    B = {s: load_ib(a.intraday_db or a.db, s) if a.source == "ib" else load_yahoo(a.intraday_dir, s, a.bars) for s in ("SPY", "QQQ")}
    if not B["SPY"] or not B["QQQ"]:
        raise SystemExit("no SPY/QQQ extended-hours 5-min bars in the BarStore; fetch them first:\n"
                         '  historical fetch SPY --bar-size "5 mins" --duration "1 M" --no-rth')
    px = {s: load_daily(a.daily_dir, s) for s in ("SPY", "QQQ", "GLD")}
    days = sorted(set.intersection(*(set(v) for v in px.values())))
    rows = []
    for p, d in zip(days, days[1:]):
        s, q = B["SPY"].get(d, {}), B["QQQ"].get(d, {})
        pre, early = last_before(s, 570, width), last_before(s, 480, width)
        if not pre or not early or 570 not in s or 570 not in q:
            continue
        pc = px["SPY"][p][1]; g = lambda x: (x / pc - 1) * 1e4
        path = [g(s[m][1]) for m in s if 240 <= m < 570]
        r = dict(d=d, prev=p, pre=g(pre), early=g(early), open=g(s[570][0]), hi=max(path), lo=min(path),
                 gld=px["GLD"][d][0] / px["GLD"][p][1] - 1)
        for sym, b in (("SPY", s), ("QQQ", q)):
            c = px[sym][d][1]
            for e in entries:
                r[sym, e] = (c / b[hm(e)][0] - 1) * 1e4 if hm(e) in b else None
        rows.append(r)
    print(f"{a.source} {a.bars if a.source=='yahoo' else '5 mins'}: {len(rows)} sessions {rows[0]['d']} .. {rows[-1]['d']}")
    dv = sorted(abs(r["open"] - r["pre"]) for r in rows)
    up_o, up_p = {r["d"] for r in rows if r["open"] > 50}, {r["d"] for r in rows if r["pre"] > 50}
    print(f"last premarket price vs opening print: median {dv[len(dv)//2]:.1f} bp, 95th pct {dv[int(.95*len(dv))]:.1f}; "
          f"gap>50 days: open {len(up_o)}, premarket {len(up_p)}, both {len(up_o & up_p)}")
    hdr = f"  {'signal / entry -> close':<46}{'n':>5} {'NET bp':>7} {'t':>6}  {'95% CI':>15} {'win':>6} {'1st half':>7} {'2nd half':>7}"
    for sym in ("SPY", "QQQ"):
        def show(lab, f, e):
            row(f"{lab}, in {e}", [r[sym, e] for r in rows if f(r) and r[sym, e] is not None])
        print(f"\n=== buy {sym} ===\n{hdr}")
        show("every day", lambda r: True, "09:30")
        show("OPEN print gap >50 (not tradable)", lambda r: r["open"] > 50, "09:30")
        for e in entries: show("premarket gap >50", lambda r: r["pre"] > 50, e)
        for x in (25, 75, 100): show(f"premarket gap >{x}", lambda r: r["pre"] > x, "09:30")
        show("gap >50 already by 08:00", lambda r: r["early"] > 50, "09:30")
        near = lambda r: r["hi"] - r["pre"] <= 0.25 * (r["hi"] - r["lo"])
        show("pre >50, in top quarter of premkt range", lambda r: r["pre"] > 50 and near(r), "09:30")
        show("pre >50, faded off premarket high", lambda r: r["pre"] > 50 and not near(r), "09:30")
        show("pre >50 and rising since 08:00", lambda r: r["pre"] > 50 and r["pre"] > r["early"], "09:30")
        show("pre >50 and falling since 08:00", lambda r: r["pre"] > 50 and r["pre"] <= r["early"], "09:30")
        show("pre >50 and GLD overnight loss", lambda r: r["pre"] > 50 and r["gld"] < 0, "09:30")
    with tempfile.TemporaryDirectory() as tmp:
        dec, nh, _ = no_hold_days.classify(no_hold_days.load_bars(a.db), Path(tmp))
    before = dict(zip(dec[1:], dec)); cash = {d for d in nh}
    sel = [r for r in rows if r["d"] in cash and before[r["d"]] == r["prev"]]
    print(f"\n=== plugin's replayed cash days only ({len(sel)}) ===\n{hdr}")
    for sym in ("SPY", "QQQ"):
        for e in entries: row(f"{sym}, premarket gap >50, in {e}", [r[sym, e] for r in sel if r["pre"] > 50 and r[sym, e] is not None])
    # daily-bar context: is the interim window representative of the lead?
    print(f"\n=== opening-print gap >50 on daily bars, by period ===\n{hdr}")
    for sym in ("SPY", "QQQ"):
        for lo, hi in ((2004, 2016), (2017, 2023), (2024, 2026)):
            row(f"{sym} {lo}-{hi}", [(px[sym][d][1] / px[sym][d][0] - 1) * 1e4 for p, d in zip(days, days[1:])
                if lo <= d.year <= hi and px["SPY"][d][0] / px["SPY"][p][1] - 1 > .005])


if __name__ == "__main__":
    main()
