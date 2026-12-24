#!/usr/bin/env python3
"""
open_edge_scan.py — is there ANY open->close edge for the cash the 09:30 GLD
sale frees up? Follow-up to gap_to_equity.py, including its inversion (long
equities after a GLD overnight GAIN, short them after a LOSS).

Signals use only data known at the open. Each signal x target is traded in the
direction that worked in DISCOVERY (to 2016) and then scored once, net of cost,
in HOLDOUT (2017 on). Family-wise p comes from circularly shifting the target
returns against the signals and keeping the largest |t| of the whole family.

Optimistic by construction: gap signals are read off the same opening print the
trade is assumed to fill at. gap_to_equity.py's tables covered the holdout
years, so GLD-gap signals are not truly unseen there.

    python3 open_edge_scan.py --daily-dir DIR
"""
import argparse, math, tempfile
from datetime import date
from pathlib import Path
import numpy as np
import no_hold_days
from gap_to_equity import load_daily

COST = 1.5   # bp per round trip, one ETF, ~$19.5k position
SPLIT = date(2017, 1, 1)
TARGETS = ["SPY", "QQQ", "TLT", "GLD"]


def tcol(S, R):
    """t of mean of R[:,k] over days where S[:,j] is on -> (n, mean, t) arrays [j,k]"""
    S = S.astype(float); n = S.sum(0)[:, None]
    m = S.T @ R / n
    v = (S.T @ R**2 / n - m**2) * n / (n - 1)
    return n[:, 0], m, m / np.sqrt(v / n)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--daily-dir", required=True)
    ap.add_argument("--db", default=str(Path(__file__).resolve().parents[3] / "historical" / "bars.db"))
    a = ap.parse_args()
    px = {s: load_daily(a.daily_dir, s) for s in ("SPY", "QQQ", "TLT", "GLD", "UUP")}
    days = sorted(set.intersection(*(set(v) for v in px.values())))
    O = {s: np.array([px[s][d][0] for d in days]) for s in px}
    C = {s: np.array([px[s][d][1] for d in days]) for s in px}
    N = len(days)
    lag = lambda x, k=1: np.r_[np.full(k, np.nan), x[:-k]]
    gap = {s: (O[s] / lag(C[s]) - 1) * 1e4 for s in px}
    day = {s: (C[s] / O[s] - 1) * 1e4 for s in px}
    ret = np.r_[np.nan, C["SPY"][1:] / C["SPY"][:-1] - 1]
    sma = lambda x, k: np.array([np.nan if i < k else x[i - k:i].mean() for i in range(N)])  # through d-1
    vol = np.array([np.nan if i < 21 else ret[i - 20:i].std() for i in range(N)])
    vmed = np.array([np.nan if i < 273 else np.median(vol[i - 252:i]) for i in range(N)])
    g = {k: sma(C[s], n) for k, s, n in (("u5", "UUP", 5), ("u20", "UUP", 20), ("t5", "TLT", 5), ("t20", "TLT", 20))}
    pc = {s: lag(C[s]) for s in px}
    wd = np.array([d.weekday() for d in days])
    first = np.array([i > 0 and days[i].month != days[i-1].month for i in range(N)])
    # last session of a month is knowable from the exchange calendar
    last = np.r_[first[1:], False]
    sig = {
        "GLD night loss": gap["GLD"] < 0, "GLD night gain (inverse)": gap["GLD"] > 0,
        "GLD loss >50": gap["GLD"] < -50, "GLD gain >50": gap["GLD"] > 50,
        "GLD loss >100": gap["GLD"] < -100, "GLD gain >100": gap["GLD"] > 100,
        "GLD loss >150": gap["GLD"] < -150, "GLD gain >150": gap["GLD"] > 150,
        "SPY gap <-50": gap["SPY"] < -50, "SPY gap >50": gap["SPY"] > 50,
        "GLD & SPY both gap down": (gap["GLD"] < 0) & (gap["SPY"] < 0),
        "GLD down, SPY up": (gap["GLD"] < 0) & (gap["SPY"] > 0),
        "GLD up, SPY down": (gap["GLD"] > 0) & (gap["SPY"] < 0),
        "TLT gap <-30": gap["TLT"] < -30, "TLT gap >30": gap["TLT"] > 30,
        "UUP gap <-20": gap["UUP"] < -20, "UUP gap >20": gap["UUP"] > 20,
        "SPY fell prior day >1%": lag(ret) < -.01, "SPY rose prior day >1%": lag(ret) > .01,
        "GLD fell prior daytime >50": lag(day["GLD"]) < -50, "GLD rose prior daytime >50": lag(day["GLD"]) > 50,
        "SPY above 200d": pc["SPY"] > sma(C["SPY"], 200), "SPY below 200d": pc["SPY"] < sma(C["SPY"], 200),
        "SPY vol above median": vol > vmed, "SPY vol below median": vol <= vmed,
        "USD up & bonds down (cash-like)": (g["u5"] > g["u20"]) & (g["t5"] < g["t20"]),
        "month turn (last+first)": first | last,
        **{n: wd == i for i, n in enumerate(["Mon", "Tue", "Wed", "Thu", "Fri"])},
    }
    names = list(sig); S = np.column_stack([sig[k] for k in names])[273:]
    R = np.column_stack([day[t] for t in TARGETS])[273:]
    D = days[273:]; k = sum(d < SPLIT for d in D)
    print(f"{len(names)} signals x {len(TARGETS)} targets = {len(names)*4} tests; "
          f"discovery {D[0]}..{D[k-1]} ({k}), holdout {D[k]}..{D[-1]} ({len(D)-k})")

    def fwer(S, R, reps=1000, rng=np.random.default_rng(7)):
        return np.array([np.abs(tcol(S, np.roll(R, s, 0))[2]).max()
                         for s in rng.integers(20, len(R) - 20, reps)])
    n1, m1, t1 = tcol(S[:k], R[:k]); n2, m2, t2 = tcol(S[k:], R[k:]); nf, mf, tf = tcol(S, R)
    null1, nullf = fwer(S[:k], R[:k]), fwer(S, R)
    sg = np.sign(m1)
    n0 = sg * m2 - COST
    print(f"discovery family-wise 5% bar |t|>{np.quantile(null1,.95):.2f}; whole-sample bar |t|>{np.quantile(nullf,.95):.2f}")
    print(f"signs that persisted into holdout: {np.mean(sg*m2>0)*100:.0f}% (coin flip = 50%); "
          f"net positive after cost: {np.mean(n0>0)*100:.0f}%; "
          f"corr(discovery t, holdout t) = {np.corrcoef(t1.ravel(), t2.ravel())[0,1]:+.2f}")

    def show(j, q):
        print(f"  {names[j]:>32} {'long' if sg[j,q]>0 else 'short':>5} {TARGETS[q]} |{n1[j]:>5.0f} {sg[j,q]*m1[j,q]:>6.1f} {abs(t1[j,q]):>5.2f}"
              f" {np.mean(null1>=abs(t1[j,q])):>5.2f} |{n2[j]:>5.0f} {n0[j,q]:>7.1f} {n0[j,q]/(m2[j,q]/t2[j,q]):>6.2f} |{sg[j,q]*tf[j,q]:>6.2f} {np.mean(nullf>=abs(tf[j,q])):>5.2f}")
    hdr = (f"  {'signal':>32} {'trade':>9} |{'n':>5} {'gross':>6} {'t':>5} {'FWp':>5} |{'n':>5} {'NET':>7} {'t':>6} |{'all t':>6} {'FWp':>5}"
           "\n" + " " * 44 + "|     DISCOVERY           |      HOLDOUT        | WHOLE")
    print("\n=== top 12 by discovery t, scored in holdout ===\n" + hdr)
    for x in np.argsort(-np.abs(t1).ravel())[:12]: show(*divmod(int(x), 4))
    print("\n=== top 8 by whole-sample |t| (hindsight) ===\n" + hdr)
    for x in np.argsort(-np.abs(tf).ravel())[:8]: show(*divmod(int(x), 4))
    print("\n=== the inversion ===\n" + hdr)
    for j in range(2):
        for q in (0, 1): show(j, q)

    with tempfile.TemporaryDirectory() as tmp:
        dec, nh, _ = no_hold_days.classify(no_hold_days.load_bars(a.db), Path(tmp))
    ix = {d: i for i, d in enumerate(D)}; before = dict(zip(dec[1:], dec))
    c = [ix[d] for d in nh if d in ix and D[ix[d]-1] == before[d]]
    nc, mc, tc = tcol(S[c], R[c])
    print(f"\n=== on the plugin's replayed cash days ({len(c)}, {D[c[0]]}..{D[c[-1]]}), fixed directions, net bp ===")
    want = [("GLD night gain (inverse)", 0, 1), ("GLD night gain (inverse)", 1, 1), ("GLD night loss", 0, -1),
            ("GLD night loss", 1, -1), ("GLD night loss", 3, -1), ("GLD loss >100", 3, -1), ("GLD loss >150", 3, -1)]
    want += [(names[j], q, sg[j, q]) for j, q in (divmod(int(x), 4) for x in np.argsort(-np.abs(t1).ravel())[:5])]
    for s, q, z in want:
        j = names.index(s); se = abs(mc[j, q] / tc[j, q]); net = z * mc[j, q] - COST
        print(f"  {s:>32} {'long' if z>0 else 'short':>5} {TARGETS[q]} n={nc[j]:>4.0f} net {net:>6.1f}  t={net/se:>5.2f}")


if __name__ == "__main__":
    main()
