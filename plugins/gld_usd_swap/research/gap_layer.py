#!/usr/bin/env python3
"""
gap_layer.py — should the overnight gap override the open decision?

MOTIVATION. The night buy of 2026-10-13 (MOC 51 GLD @ 381.67, live account)
was worth -176 bp by the next open, a 2nd-percentile night. The
question it raises is not about the overnight leg, which is the strategy's
whole edge and is held unconditionally. It is about the 09:30 decision that
follows: having taken that hit, is selling at the open right, or should the
day be held?

The 15:45 composite regime cannot answer this. It is computed before the gap
exists. The gap is the one piece of information the open decision has that the
close decision did not, which is what makes it a candidate for a layer ON TOP
of the existing matrix rather than a fourth vote inside it.

    night gap  g = (open_d - close_{d-1}) / close_{d-1}
    daytime    r = (close_d - open_d) / open_d

LAYERS TESTED (each overrides the regime's open decision)

    exit(X)   gap <= -X  ->  sit out the day even if the regime says gold
    hold(X)   gap >= +X  ->  hold the day even if the regime says cash
    both(X)   both of the above

FINDING. Both tails continue rather than revert, and the bad tail is the
stronger one. Daytime return falls monotonically as the night gets worse —
-5 bp after a [-150,-100) night, -16 bp after [-200,-150), -47 bp after
< -300 — against an unconditional +0.4 bp. So on a night like 2026-10-13 the
day keeps falling, and selling at the open is not merely defensible: it is
doing its most valuable work on exactly that kind of session. There is no
case anywhere in the sweep for holding the day BECAUSE the night was bad.

BUT THE LAYER STILL EARNS NOTHING, because the matrix has already acted. The
regime is gold on only 33.8% of sessions overall and the bad-gap sessions are
not enriched for it: of 133 sessions with a gap <= -100, just 50 are gold, so
that is all exit(-100) can flip out of 2358. Paired against the baseline the
difference is +0.15 bp per session, t = 0.57, p = 0.57. Every variant in
part B lands inside 0.3 bp of the others, which is where every other
comparison in this strategy has also landed.

Read part A's significance with care. The threshold sweep is 22 tests and the
smallest p is 0.048, so no single cell survives a multiplicity correction.
The evidence is the MONOTONICITY across adjacent bins, which a lucky cell
does not produce. The far tails are thin (n = 15 below -300) and at
gap <= -200 the gold-regime subset actually averages +43 bp on n = 7 — noise,
and a reminder not to set the threshold out there.

Horizons are set by the shortest input; the layer itself needs only GLD and
so is measured over the full daily history. The decision-matrix overlay is
limited by TLT at 2016-02-03.

    python3 gap_layer.py --db PATH
"""
import argparse
import math
import sqlite3
import statistics as st
from collections import defaultdict

RT_COST_BP = 1.44        # 2 x 0.72 bp/side, measured from live GLD fills
THRESHOLDS = (25, 50, 75, 100, 125, 150, 175, 200, 250, 300, 400)
BINS = [(-1e9, -300), (-300, -200), (-200, -150), (-150, -100), (-100, -50),
        (-50, 0), (0, 50), (50, 100), (100, 150), (150, 200), (200, 300), (300, 1e9)]


def daily(db, symbols):
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    marks = ",".join("?" * len(symbols))
    out = defaultdict(dict)
    for sym, d, o, c in con.execute(
            f"""select symbol, date(bar_dt_utc), open, close from bars
                where bar_size='1 day' and what_to_show='TRADES'
                  and symbol in ({marks}) order by date(bar_dt_utc)""", symbols):
        out[sym][d] = (o, c)
    return out


def sma_gap(closes, i, fast, slow):
    if i < slow - 1:
        return None
    s = sum(closes[i - slow + 1:i + 1]) / slow
    return (sum(closes[i - fast + 1:i + 1]) / fast - s) / s if s else None


def tstat(xs):
    n = len(xs)
    if n < 3:
        return float("nan"), float("nan")
    m, sd = st.mean(xs), st.stdev(xs)
    if sd == 0:
        return float("nan"), float("nan")
    t = m / (sd / math.sqrt(n))
    return t, math.erfc(abs(t) / math.sqrt(2))


def part_a(gld):
    """The layer on its own, over the whole GLD history."""
    days = sorted(gld)
    rows = []
    for prev, cur in zip(days, days[1:]):
        pc = gld[prev][1]
        o, c = gld[cur]
        if pc and o and c:
            rows.append((cur, (o - pc) / pc * 1e4, (c - o) / o * 1e4))

    gaps = [r[1] for r in rows]
    print(f"=== A. daytime return by degree of the night before "
          f"(GLD, n={len(rows)}, {rows[0][0]} .. {rows[-1][0]}) ===")
    print(f"  night gap sd {st.stdev(gaps):.0f} bp\n")
    print(f"  {'night gap bin (bp)':>20} {'n':>5} {'mean day':>9} {'t':>6} {'p':>6} {'hit%':>6}")
    for lo, hi in BINS:
        xs = [r[2] for r in rows if lo <= r[1] < hi]
        if len(xs) < 3:
            continue
        lab = f">= {lo:.0f}" if hi > 1e8 else (f"< {hi:.0f}" if lo < -1e8 else f"[{lo:.0f},{hi:.0f})")
        t, p = tstat(xs)
        hit = 100 * sum(1 for x in xs if x > 0) / len(xs)
        print(f"  {lab:>20} {len(xs):>5} {st.mean(xs):>9.2f} {t:>6.2f} {p:>6.3f} {hit:>6.1f}"
              f"{'  *' if p < 0.05 else ''}")

    print(f"\n  {'X (bp)':>7} | {'n':>5} {'mean day':>9} {'t':>6} {'p':>6}  gap <= -X"
          f"  | {'n':>5} {'mean day':>9} {'t':>6} {'p':>6}  gap >= +X")
    for X in THRESHOLDS:
        dn = [r[2] for r in rows if r[1] <= -X]
        up = [r[2] for r in rows if r[1] >= X]
        td, pd = tstat(dn)
        tu, pu = tstat(up)
        print(f"  {X:>7} | {len(dn):>5} {st.mean(dn):>9.2f} {td:>6.2f} {pd:>6.3f}            "
              f"  | {len(up):>5} {st.mean(up):>9.2f} {tu:>6.2f} {pu:>6.3f}")
    base = [r[2] for r in rows]
    t, p = tstat(base)
    print(f"\n  unconditional daytime: n={len(base)} mean {st.mean(base):.2f} bp "
          f"t={t:.2f} p={p:.3f} sd={st.stdev(base):.0f}")
    return rows


def part_b(px, fast, slow, mfast, mslow):
    """The layer bolted onto the existing composite decision matrix."""
    regs = ["UUP", "TLT", "RINF"]
    gld = px["GLD"]
    days = sorted(set(gld) & set.intersection(*(set(px[s]) for s in regs)))
    closes = {s: [px[s][d][1] for d in days] for s in regs}
    gclose = [gld[d][1] for d in days]

    over, intra, regime = [], [], []
    for i in range(len(days) - 1):
        gaps = [sma_gap(closes[s], i, fast, slow) for s in regs]
        meta = sma_gap(gclose, i, mfast, mslow)
        if any(g is None for g in gaps) or meta is None:
            continue
        o1, c1 = gld[days[i + 1]]
        over.append((o1 - gclose[i]) / gclose[i] * 1e4)
        intra.append((c1 - o1) / o1 * 1e4)
        votes = [(gaps[j] < 0) if s == "UUP" else (gaps[j] > 0)
                 for j, s in enumerate(regs)]
        # mirrors plugin._recompute_regime: RINF only joins in a GLD uptrend
        gold = (votes[0] and (votes[1] or votes[2])) if meta > 0 else (votes[0] and votes[1])
        regime.append("gold" if gold else "cash")

    n = len(over)
    print(f"\n=== B. the layer inside the existing decision matrix "
          f"(n={n}, {days[0]} .. {days[-1]}) ===")

    def score(hold_flags, label):
        s = [over[i] + (intra[i] if hold_flags[i] else 0.0) for i in range(n)]
        trades = sum(1 for h in hold_flags if not h) / n
        m, sd = st.mean(s), st.stdev(s)
        cost = trades * RT_COST_BP
        print(f"  {label:34}{m:>7.2f}{cost:>7.2f}{m-cost:>7.2f}{sd:>8.1f}"
              f"{(m-cost)/sd*math.sqrt(252):>8.2f}")
        return m - cost

    base_hold = [r == "gold" for r in regime]
    print(f"  {'variant':34}{'gross':>7}{'cost':>7}{'net':>7}{'sd':>8}{'Sharpe':>8}")
    net0 = score(base_hold, "current (exit on cash)")
    score([True] * n, "always hold intraday")
    score([False] * n, "overnight only")
    print()
    for X in (100, 150, 200):
        score([base_hold[i] and over[i] > -X for i in range(n)], f"current + exit(gap <= -{X})")
    for X in (100, 150, 200):
        score([base_hold[i] or over[i] >= X for i in range(n)], f"current + hold(gap >= +{X})")
    for X in (100, 150, 200):
        score([(base_hold[i] or over[i] >= X) and over[i] > -X for i in range(n)],
              f"current + both(+/-{X})")
    print(f"\n  baseline net {net0:.2f} bp; cost is {RT_COST_BP} bp per round trip, "
          f"charged on every session the day is sat out.")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--fast", type=int, default=5)
    ap.add_argument("--slow", type=int, default=20)
    ap.add_argument("--meta-fast", type=int, default=20)
    ap.add_argument("--meta-slow", type=int, default=60)
    a = ap.parse_args()

    px = daily(a.db, ["GLD", "UUP", "TLT", "RINF"])
    part_a(px["GLD"])
    part_b(px, a.fast, a.slow, a.meta_fast, a.meta_slow)


if __name__ == "__main__":
    main()
