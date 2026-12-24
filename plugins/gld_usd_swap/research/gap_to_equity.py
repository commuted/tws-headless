#!/usr/bin/env python3
"""
gap_to_equity.py — when the 09:30 GLD sale realises a loss, should the cash
spend the day in SPY / QQQ instead of sitting idle until the 16:00 MOC rebuy?

    loss L = -(GLD open_d - GLD close_{d-1}) / GLD close_{d-1}    (graded, bp)
    overlay = w(L) * (E close_d - E open_d) / E open_d            E = SPY, QQQ, 50/50

The overlay can only run on sessions the plugin sells, i.e. prior-close regime
CASH. Two regimes are used:
  replay  the plugin's own code over cached 5-min bars (no_hold_days.classify)
  proxy   gap_layer.py's daily-bar 5/20 + 20/60 SMA approximation (long history)

The BarStore has no SPY/QQQ and no daily bars, so daily open/close come from
Yahoo chart JSON files, one <SYMBOL>.json per symbol in --daily-dir:
  https://query1.finance.yahoo.com/v8/finance/chart/SPY?period1=1100000000&period2=1798000000&interval=1d
Part 0 checks that feed against the BarStore's GLD bars.

    python3 gap_to_equity.py --daily-dir DIR
"""
import argparse, json, math, random, statistics as st, tempfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import no_hold_days
from gap_layer import sma_gap, tstat

ET = ZoneInfo("America/New_York")
# Commission is the $1.00 floor per order (measured; bar_predict/costs.py), so
# cost in bp depends on slice size. SLIP covers entry half-spread + sale fees.
SLIP_BP = 0.5
BINS = [(0, 25), (25, 50), (50, 100), (100, 150), (150, 200), (200, 1e9)]


def load_daily(folder, sym):
    r = json.loads((Path(folder) / f"{sym}.json").read_text())["chart"]["result"][0]
    q = r["indicators"]["quote"][0]
    return {datetime.fromtimestamp(t, timezone.utc).astimezone(ET).date(): (o, c)
            for t, o, c in zip(r["timestamp"], q["open"], q["close"]) if o and c}


def mean_t(xs):
    if len(xs) < 3:
        return f"{len(xs):>5} {'-':>7} {'-':>6}"
    return f"{len(xs):>5} {st.mean(xs):>7.1f} {tstat(xs)[0]:>6.2f}"


def welch(a, b):
    d = st.mean(a) - st.mean(b)
    return d, d / math.sqrt(st.variance(a) / len(a) + st.variance(b) / len(b))


def validate(db, gld):
    import sqlite3
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    ib = {}
    for ts, o, c in con.execute("""select bar_dt_utc, open, close from bars where symbol='GLD'
            and bar_size='5 mins' and use_rth=1 and what_to_show='TRADES' order by bar_dt_utc"""):
        t = datetime.fromisoformat(ts).replace(tzinfo=timezone.utc).astimezone(ET)
        if (t.hour, t.minute) == (9, 30):
            ib[t.date()] = [o, None]
        elif (t.hour, t.minute) == (15, 55) and t.date() in ib:
            ib[t.date()][1] = c
    days = [d for d in sorted(ib) if d in gld and ib[d][1]]
    for k, name in ((0, "open"), (1, "close")):
        e = sorted(abs(gld[d][k] / ib[d][k] - 1) * 1e4 for d in days)
        print(f"  GLD {name:5} feed vs IB 5-min: n={len(e)} median |diff| {e[len(e)//2]:.2f} bp, "
              f"95th pct {e[int(.95*len(e))]:.2f}, max {e[-1]:.1f}")


def graded(rows, title):
    print(f"\n=== {title} (n={len(rows)}, {rows[0]['d']} .. {rows[-1]['d']}) ===")
    print("  open->close return, bp gross")
    print(f"  {'overnight GLD':>14} |{'n':>5} {'GLD':>7} {'t':>6} |{'n':>5} {'SPY':>7} {'t':>6} |{'n':>5} {'QQQ':>7} {'t':>6}")

    def line(lab, sel):
        print(f"  {lab:>14} |" + " |".join(mean_t([r[s] for r in sel]) for s in ("GLD", "SPY", "QQQ")))
    for lo, hi in BINS:
        lab = f"loss {lo}-{hi}" if hi < 1e8 else f"loss >{lo}"
        line(lab, [r for r in rows if lo < r["loss"] <= hi])
    loss, gain = [r for r in rows if r["loss"] > 0], [r for r in rows if r["loss"] <= 0]
    line("ANY LOSS", loss)
    line("gain/flat", gain)
    for s in ("SPY", "QQQ"):
        d, t = welch([r[s] for r in loss], [r[s] for r in gain])
        x, y = [r["loss"] for r in loss], [r[s] for r in loss]
        rho = st.correlation(x, y, method="ranked")
        print(f"  {s}: loss days minus gain days {d:+.1f} bp (t={t:.2f}); rank corr(loss size, day) "
              f"{rho:+.3f} (t={rho*math.sqrt((len(x)-2)/(1-rho*rho)):.2f})")


RULES = [("any loss", lambda L: 1.0 if L > 0 else 0.0),
         ("loss > 50", lambda L: 1.0 if L > 50 else 0.0),
         ("loss > 100", lambda L: 1.0 if L > 100 else 0.0),
         ("graduated L/200", lambda L: min(1.0, max(0.0, L / 200))),
         ("inverse 1-L/200", lambda L: max(0.0, 1 - L / 200) if L > 0 else 0.0),
         ("every cash day", lambda L: 1.0)]


def overlay(rows, title, slice_usd):
    n, yrs = len(rows), len(rows) / 252
    base = [-r["loss"] + (r["GLD"] if r["hold"] else 0.0) for r in rows]
    cash = [r for r in rows if not r["hold"]]
    print(f"\n=== {title} (n={n}, {rows[0]['d']} .. {rows[-1]['d']}; "
          f"{len(cash)} cash days, {sum(r['loss'] > 0 for r in cash)} with a loss) ===")

    def risk(s):
        eq = pk = dd = 0.0
        for x in s:
            eq += math.log1p(x / 1e4); pk = max(pk, eq); dd = max(dd, pk - eq)
        return st.mean(s) / st.stdev(s) * math.sqrt(252), 100 * (1 - math.exp(-dd))
    sh, dd = risk(base)
    print(f"  current strategy (GLD legs, before its own costs): Sharpe {sh:.2f}, max DD {dd:.1f}%")
    print(f"  {'into':>6} {'rule':>16} {'trades':>6} {'gross':>7} {'net':>7} {'t':>6} {'1st half':>8} {'2nd half':>8}"
          f" {'%/yr':>6} {'Sharpe':>7} {'maxDD%':>7}   (gross/net: bp per overlay day)")
    pv = []
    for e in ("SPY", "QQQ", "50/50"):
        orders = 4 if e == "50/50" else 2
        for name, w in RULES:
            add = []
            for r in rows:
                k = 0.0 if r["hold"] else w(r["loss"])
                ret = (r["SPY"] + r["QQQ"]) / 2 if e == "50/50" else r[e]
                # the $1 floor does not shrink with a partial position
                add.append((k, k * ret, k * (ret - SLIP_BP) - (orders / slice_usd * 1e4 if k else 0)))
            act = [a for a in add if a[0]]
            if len(act) < 5:
                continue
            net = [a[2] for a in act]
            t, p = tstat(net)
            pv.append((p, t, f"{e} {name}"))
            h = [st.mean([a[2] for a in part if a[0]] or [0]) for part in (add[:n // 2], add[n // 2:])]
            sh, dd = risk([b + a[2] for b, a in zip(base, add)])
            print(f"  {e:>6} {name:>16} {len(act):>6} {st.mean([a[1] for a in act]):>7.1f} {st.mean(net):>7.1f}"
                  f" {t:>6.2f} {h[0]:>8.1f} {h[1]:>8.1f} {sum(net)/100/yrs:>6.2f} {sh:>7.2f} {dd:>7.1f}")
    pv.sort()
    print(f"  best |t| cell: {pv[0][2]}, t={pv[0][1]:.2f}, raw p={pv[0][0]:.3f}, "
          f"Bonferroni over {len(pv)} = {min(1, pv[0][0]*len(pv)):.2f}")
    # does "the sale lost money" select better equity days than random cash days?
    rng = random.Random(7)
    k = sum(r["loss"] > 0 for r in cash)
    for e in ("SPY", "QQQ"):
        xs = [r[e] for r in cash]
        obs = st.mean([r[e] for r in cash if r["loss"] > 0])
        hits = sum(st.mean(rng.sample(xs, k)) >= obs for _ in range(4000)) / 4000
        print(f"  {e}: random {k} cash days do as well as the loss days {100*hits:.0f}% of the time")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--daily-dir", required=True)
    ap.add_argument("--db", default=str(Path(__file__).resolve().parents[3] / "historical" / "bars.db"))
    ap.add_argument("--slice-usd", type=float, default=19500, help="GLD position value (51 sh live)")
    a = ap.parse_args()

    px = {s: load_daily(a.daily_dir, s) for s in ("SPY", "QQQ", "GLD", "UUP", "TLT", "RINF")}
    print("=== 0. data check ===")
    validate(a.db, px["GLD"])

    days = sorted(set(px["GLD"]) & set(px["SPY"]) & set(px["QQQ"]))
    rows, prev = {}, {}
    for p, d in zip(days, days[1:]):
        o, pc = px["GLD"][d][0], px["GLD"][p][1]
        rows[d] = dict(d=d, loss=-(o / pc - 1) * 1e4,
                       **{s: (px[s][d][1] / px[s][d][0] - 1) * 1e4 for s in ("GLD", "SPY", "QQQ")})
        prev[d] = p
    graded(list(rows.values()), "A. all nights, regime ignored")
    graded([r for d, r in rows.items() if d.year >= 2016], "A2. same, 2016 on")

    # proxy regime
    regs = ["UUP", "TLT", "RINF"]
    dd = sorted(set(px["GLD"]) & set.intersection(*(set(px[s]) for s in regs)))
    cl = {s: [px[s][d][1] for d in dd] for s in regs + ["GLD"]}
    proxy = {}
    for i, d in enumerate(dd):
        u, t, r = (sma_gap(cl[s], i, 5, 20) for s in regs)
        m = sma_gap(cl["GLD"], i, 20, 60)
        if m is not None:
            proxy[d] = u < 0 and (t > 0 or (m > 0 and r > 0))
    longrows = [dict(r, hold=proxy[prev[d]]) for d, r in rows.items() if prev[d] in proxy]
    overlay(longrows, "B. overlay, daily-proxy regime", a.slice_usd)

    # true regime; a pair spanning a hole in the 5-min cache is not a next-day decision
    with tempfile.TemporaryDirectory() as tmp:
        decided, no_hold, hold = no_hold_days.classify(no_hold_days.load_bars(a.db), Path(tmp))
    before = dict(zip(decided[1:], decided))
    real = [dict(rows[d], hold=d in set(hold)) for d in sorted(no_hold + hold)
            if d in rows and prev[d] == before[d]]
    print(f"\n  5-min replay: {len(real)} usable of {len(no_hold)+len(hold)} decisions")
    overlay(real, "C. overlay, plugin's own regime replayed", a.slice_usd)


if __name__ == "__main__":
    main()
