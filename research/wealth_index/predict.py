"""
predict.py: does anything PREDICT next year's change in housing burden?

The frequency bands can't test momentum: a band-passed rate of change leads
its own level by a quarter cycle by construction, so momentum "leads" in
every band. The honest test is prediction, out of sample.

Target: y(t) = ln B(t+4) - ln B(t), next year's change in burden
(B from housing.py: price / (median earnings x annuity factor of the rate)).

Models, each adding to the one before:
  M0  constant                                      (burden drifts)
  M1  + own past year's change, ln B(t) - ln B(t-4)  MOMENTUM in burden
  M2  + level ln B(t)                                VALUATION (mean reversion)
Then, each added to M2 on its own:
  + price momentum      ln P(t) - ln P(t-4)          raw price feedback
  + standards change    sum of net tightening, t-3..t
  + standards level     running sum of net tightening
  + credit growth       change in ln(mortgage debt / income) over the year
  + rate change         change in the 30-year rate over the year

In sample: OLS with Newey-West standard errors (overlapping 4-quarter
targets make residuals serially correlated; 6 lags).

Out of sample: walk-forward with an expanding window. Each forecast for
y(t) uses coefficients fitted only on targets fully known by t, i.e. on
rows up to t-4. Reported as out-of-sample R^2 against M0 (positive: beats
the drifting constant) and the gain over M2 (positive: the addition helps
beyond momentum + valuation).

Run from this directory:  python predict.py
"""
import numpy as np
import pandas as pd
import statsmodels.api as sm

from bands import lending_standards
from fred import fetch
from housing import OUT, assemble, quarterly

H = 4
FIRST_FORECAST = "1995Q1"     # walk-forward starts after ~15 years of data
MIN_TRAIN = 40


def frame() -> pd.DataFrame:
    df = assemble()
    lnB = np.log(df["burden"])
    lnP = np.log(df["price"])
    mort = quarterly(fetch("HHMSDODNS"))
    dspi = quarterly(fetch("DSPI"))
    std = lending_standards()
    x = pd.DataFrame(index=df.index)
    x["y"] = lnB.shift(-H) - lnB
    x["burden_mom"] = lnB - lnB.shift(H)
    x["burden_level"] = lnB
    x["price_mom"] = lnP - lnP.shift(H)
    x["std_change"] = std.rolling(4).sum()
    x["std_level"] = std.cumsum()
    x["credit_growth"] = np.log(mort / dspi).diff(H)
    x["rate_change"] = df["rate"].diff(H)
    return x


def fit(data: pd.DataFrame, cols: list):
    X = sm.add_constant(data[cols]) if cols else np.ones((len(data), 1))
    return sm.OLS(data["y"], X).fit(cov_type="HAC", cov_kwds={"maxlags": 6})


def walk_forward(data: pd.DataFrame, cols: list) -> pd.Series:
    preds = {}
    idx = data.index
    for i, t in enumerate(idx):
        if t < pd.Period(FIRST_FORECAST, "Q"):
            continue
        train = data.iloc[: max(0, i - H + 1)]       # targets known by t
        if len(train) < MIN_TRAIN:
            continue
        m = fit(train, cols)
        xt = np.r_[1.0, data.loc[t, cols].values] if cols else np.array([1.0])
        preds[t] = float(np.dot(m.params.values, xt))
    return pd.Series(preds)


def oos_r2(y, pred, bench):
    e, b = (y - pred) ** 2, (y - bench) ** 2
    return 1 - e.sum() / b.sum()


def run(data: pd.DataFrame, label: str, extras: list):
    base = ["burden_mom", "burden_level"]
    models = {"M0 constant": [], "M1 momentum": ["burden_mom"], "M2 mom+valuation": base}
    models.update({f"M2 + {e}": base + [e] for e in extras})
    print(f"\n=== {label}: {data.index[0]}..{data.index[-1]}, n={len(data)} ===\n")
    print("In sample (Newey-West t-stats):")
    for name, cols in models.items():
        if not cols:
            continue
        m = fit(data, cols)
        terms = "  ".join(f"{c}={m.params[c]:+.3f} (t={m.tvalues[c]:+.1f})" for c in cols)
        print(f"  {name:28} R2={m.rsquared:.2f}  {terms}")

    preds = {name: walk_forward(data, cols) for name, cols in models.items()}
    common = pd.concat(preds, axis=1).dropna().index
    y = data.loc[common, "y"]
    p0, p2 = preds["M0 constant"][common], preds["M2 mom+valuation"][common]
    print(f"\nOut of sample, {common[0]}..{common[-1]} ({len(common)} forecasts):")
    for name in models:
        p = preds[name][common]
        gain = "" if name.startswith(("M0", "M1", "M2 mom")) else f"   gain over M2: {oos_r2(y, p, p2):+.2f}"
        print(f"  {name:28} OOS R2 vs M0: {oos_r2(y, p, p0):+.2f}{gain}")
    return preds


def main():
    x = frame()
    extras_all = ["price_mom", "credit_growth", "rate_change"]
    full = x.dropna(subset=["y", "burden_mom", "burden_level"] + extras_all)
    run(full, "Full span (no lending standards)", extras_all)

    extras_std = ["std_change", "std_level"] + extras_all
    std = x.dropna(subset=["y", "burden_mom", "burden_level"] + extras_std)
    preds = run(std, "Lending-standards span", extras_std)

    out = pd.concat({k: v for k, v in preds.items()}, axis=1)
    out["actual"] = x["y"]
    out.to_csv(OUT / "predict_burden.csv")


if __name__ == "__main__":
    main()
