"""
bands.py: which candidate drivers move with housing burden, frequency band by
frequency band.

Burden (ln B from housing.py) is the part of house prices that income and
mortgage rates do not explain. A slow structural force (age composition)
can explain its LEVEL while saying nothing about its CHANGES; splitting
every series into frequency bands keeps those apart:

    trend           > 64 quarters (16 years)
    long cycle      32-64 quarters (8-16 years)
    business cycle  8-32 quarters (2-8 years)
    short           < 8 quarters

Bands come from the Christiano-Fitzgerald band-pass filter on ln levels
(drift removed); the trend is what is left after the three bands.

For each band and candidate: the largest |correlation| with the target over
leads/lags of up to 12 quarters (positive lag = candidate LEADS). Significance
is by phase-randomized surrogates: each surrogate keeps the candidate's power
spectrum but scrambles its timing, goes through the same filter and the same
lag search, and the p-value is the share of surrogates that do at least as
well. That accounts for both smoothness and the search over lags.

The trend band gets no test: 47 years hold two or three 16-year cycles, too
few to tell a relationship from two things that both drift.

Run from this directory:  python bands.py
"""
from pathlib import Path

import numpy as np
import pandas as pd
from statsmodels.tsa.filters.cf_filter import cffilter

from fred import fetch
from housing import OUT, assemble, dfa_housing, quarterly

BANDS = {"long 8-16y": (32, 64), "cycle 2-8y": (8, 32), "short <2y": (2, 8)}
MAX_LAG = 12
N_SURR = 300
RNG = np.random.default_rng(20261207)


def lending_standards() -> pd.Series:
    """Net % of banks TIGHTENING residential mortgage standards, spliced.

    Fed Senior Loan Officer survey, three question vintages:
      1990Q3-2007Q1  H0SUBLPDHMSNQ   all residential mortgages
      2007Q2-2014Q4  DRTSPM          prime mortgages
      2015Q1-        SUBLPDHMSENQ    GSE-eligible (prime) mortgages
    It is a diffusion index: each value is the CHANGE in standards that
    quarter, so the running sum is the level. Banks only: the 2003-06
    loosening ran mostly through non-bank subprime lenders, which the survey
    does not cover.
    """
    parts = [quarterly(fetch("H0SUBLPDHMSNQ")).loc[:"2007Q1"],
             quarterly(fetch("DRTSPM")).loc["2007Q2":"2014Q4"],
             quarterly(fetch("SUBLPDHMSENQ")).loc["2015Q1":]]
    return pd.concat(parts).sort_index()


def candidates(df: pd.DataFrame) -> pd.DataFrame:
    """Candidate drivers as ln levels (or levels for rates and shares)."""
    mort = quarterly(fetch("HHMSDODNS"))           # household mortgage debt, $bn
    dspi = quarterly(fetch("DSPI"))                # disposable personal income, $bn saar
    m2 = quarterly(fetch("M2SL"))
    gdp = quarterly(fetch("GDP"))
    vac = quarterly(fetch("RHVRUSQ156N"))
    p2024 = quarterly(fetch("LNU00000036"))        # population 20-24
    p16 = quarterly(fetch("CNP16OV"))              # civilian population 16+
    top1 = dfa_housing()["nw_share_top1"]

    c = pd.DataFrame(index=df.index)
    c["credit (mortgage debt / income)"] = np.log(mort / dspi)
    c["money (M2 / GDP)"] = np.log(m2 / gdp)
    c["supply (starts per household)"] = np.log(df["starts_per_1k_hh"])
    c["vacancy (homeowner)"] = vac
    # Real rent, not rent / earnings: earnings is in burden's denominator,
    # which made the earlier rent / earnings link partly mechanical.
    c["real rent (rent CPI / CPI)"] = np.log(df["rent"] / df["cpi"])
    c["demography (share aged 20-24)"] = np.log(p2024 / p16)
    c["top 1% wealth share"] = top1
    c["lending standards (cum. tightening)"] = lending_standards().cumsum()
    return c


def band(x: pd.Series, lo: int, hi: int) -> pd.Series:
    cyc, _ = cffilter(x.values, low=lo, high=hi, drift=True)
    return pd.Series(cyc, index=x.index)


def bands_of(x: pd.Series) -> dict:
    out = {name: band(x, lo, hi) for name, (lo, hi) in BANDS.items()}
    out["trend >16y"] = x - sum(out.values())
    return out


def best_lag_corr(y: np.ndarray, x: np.ndarray):
    """Largest |corr(y_t, x_{t-lag})| for lag in [-MAX_LAG, MAX_LAG]."""
    best = (0.0, 0)
    n = len(y)
    for lag in range(-MAX_LAG, MAX_LAG + 1):
        if lag >= 0:
            a, b = y[lag:], x[:n - lag]
        else:
            a, b = y[:n + lag], x[-lag:]
        if len(a) < 24:
            continue
        r = np.corrcoef(a, b)[0, 1]
        if abs(r) > abs(best[0]):
            best = (r, lag)
    return best


def surrogate(x: np.ndarray) -> np.ndarray:
    """Same power spectrum as x (after removing its linear trend), random phases."""
    t = np.arange(len(x))
    coef = np.polyfit(t, x, 1)
    resid = x - np.polyval(coef, t)
    f = np.fft.rfft(resid)
    phases = RNG.uniform(0, 2 * np.pi, len(f))
    phases[0] = 0
    if len(x) % 2 == 0:
        phases[-1] = 0
    s = np.fft.irfft(np.abs(f) * np.exp(1j * phases), n=len(x))
    return s + np.polyval(coef, t)


def analyse(target: pd.Series, cands: pd.DataFrame, label: str) -> pd.DataFrame:
    rows = []
    for name in cands.columns:
        pair = pd.concat([target, cands[name]], axis=1).dropna()
        if len(pair) < 80:
            continue
        y_all, x = pair.iloc[:, 0], pair.iloc[:, 1]
        yb = bands_of(y_all)
        xb = bands_of(x)
        surr_b = []
        for _ in range(N_SURR):
            xs = pd.Series(surrogate(x.values), index=x.index)
            surr_b.append({b: band(xs, *BANDS[b]).values for b in BANDS})
        for b in BANDS:
            r, lag = best_lag_corr(yb[b].values, xb[b].values)
            null = np.array([abs(best_lag_corr(yb[b].values, s[b])[0]) for s in surr_b])
            p = (1 + np.sum(null >= abs(r))) / (1 + N_SURR)
            rows.append({"target": label, "candidate": name, "band": b,
                         "corr": r, "lead_q": lag, "p": p,
                         "span": f"{pair.index[0]}-{pair.index[-1]}"})
        tr = np.corrcoef(yb["trend >16y"], xb["trend >16y"])[0, 1]
        rows.append({"target": label, "candidate": name, "band": "trend >16y",
                     "corr": tr, "lead_q": 0, "p": np.nan,
                     "span": f"{pair.index[0]}-{pair.index[-1]}"})
    return pd.DataFrame(rows)


def variance_shares(x: pd.Series) -> pd.Series:
    b = bands_of(x)
    dx = {k: v.diff().dropna() for k, v in b.items()}   # share of CHANGE, not level
    tot = sum(v.var() for v in dx.values())
    return pd.Series({k: v.var() / tot for k, v in dx.items()})


def main():
    pd.set_option("display.width", 170)
    pd.set_option("display.float_format", lambda v: f"{v:7.3f}")
    df = assemble()
    cands = candidates(df)
    targets = {"burden": np.log(df["burden"]), "price/build cost": np.log(df["q"])}

    print("Share of quarter-to-quarter CHANGE in each band:\n")
    vs = pd.DataFrame({k: variance_shares(v.dropna()) for k, v in targets.items()})
    vs = pd.concat([vs, pd.DataFrame({k: variance_shares(cands[k].dropna())
                                      for k in cands.columns})], axis=1)
    print(vs.T.to_string())

    res = pd.concat([analyse(v, cands, k) for k, v in targets.items()])
    OUT.mkdir(exist_ok=True)
    # Benjamini-Hochberg across every tested (target, candidate, band): the
    # q-value is the false-discovery rate at which each result would survive.
    tested = res["p"].notna()
    p = res.loc[tested, "p"].values
    order = np.argsort(p)
    m = len(p)
    q = np.empty(m)
    q[order] = np.minimum.accumulate((p[order] * m / np.arange(1, m + 1))[::-1])[::-1]
    res.loc[tested, "q_bh"] = np.minimum(q, 1.0)
    res.to_csv(OUT / "bands_results.csv", index=False)
    print(f"\n{m} tests. Survivors at a 10% false-discovery rate:")
    surv = res[res["q_bh"] <= 0.10].sort_values("q_bh")
    print(surv[["target", "candidate", "band", "corr", "lead_q", "p", "q_bh"]].to_string(index=False)
          if len(surv) else "  none")
    for t in targets:
        print(f"\n=== {t}: best correlation per band (lead_q > 0: candidate leads; "
              f"p from {N_SURR} phase-randomized surrogates) ===\n")
        tab = res[res.target == t].pivot_table(index="candidate", columns="band",
                                               values=["corr", "lead_q", "p"], aggfunc="first")
        order = ["trend >16y", "long 8-16y", "cycle 2-8y", "short <2y"]
        cols = [(m, b) for b in order for m in ("corr", "lead_q", "p") if (m, b) in tab.columns]
        print(tab[cols].to_string())


if __name__ == "__main__":
    main()
