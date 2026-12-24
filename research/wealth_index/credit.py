"""
credit.py: credit ACCESS for young buyers, and whether it explains delay.

delay.py found housing delay moving opposite to housing burden: 2006 had
high burden AND low delay (credit let people in), the post-2008 years low
burden AND high delay (credit shut them out). The candidate driver is
access, measured directly here.

Source: FHFA National Mortgage Database, new-mortgage statistics,
national, quarterly 1998-2025, market "All Mortgages (Home Purchase)"
(data/fhfa/nmdb_new_national_quarterly.csv, cut from the public zip).

Access measures (annual means of quarters):
  young_loans_per_1k   purchase loans to borrowers under 35 per year,
                       per 1,000 people aged 25-34 (BLS CPS population)
                       = TOT_ORIG x (PCT_AGE_LT25 + PCT_AGE_2534)
  pct_below_good       share of purchase borrowers with fair, poor or very
                       poor VantageScore: the width of the credit box
  ave_score            average VantageScore of purchase borrowers
  pct_low_down         share with combined LTV above 97% (under 3% down)
  pct_fthb             first-time-buyer share of purchase loans

Then: access against the housing delay domain (delay.py), in levels, in
year-to-year changes, and with access leading by 0-3 years, next to
housing burden for comparison.

Run from this directory:  python credit.py   (after delay.py)
"""
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).parent
OUT = HERE / "out"
SRC = HERE / "data" / "fhfa" / "nmdb_new_national_quarterly.csv"
POP = HERE / "data" / "bls" / "population_by_age.csv"


def access() -> pd.DataFrame:
    d = pd.read_csv(SRC)
    hp = d[d.MARKET == "All Mortgages (Home Purchase)"]
    q = hp.pivot_table(index=["YEAR", "QUARTER"], columns="SERIESID", values="VALUE1")
    q["young_loans_k"] = q.TOT_ORIG * (q.PCT_AGE_LT25 + q.PCT_AGE_2534) / 100
    q["pct_below_good"] = q.PCT_VS_FAIR + q.PCT_VS_POOR + q.PCT_VS_VERYPOOR
    a = pd.DataFrame({
        "loans_k": q.TOT_ORIG.groupby("YEAR").sum(),
        "young_loans_k": q.young_loans_k.groupby("YEAR").sum(),
        "pct_young": (q.PCT_AGE_LT25 + q.PCT_AGE_2534).groupby("YEAR").mean(),
        "pct_below_good": q.pct_below_good.groupby("YEAR").mean(),
        "ave_score": q.AVE_VANTAGESCR.groupby("YEAR").mean(),
        "pct_low_down": q.PCT_CLTV_GT97.groupby("YEAR").mean(),
        "pct_fthb": q.PCT_FTHB.groupby("YEAR").mean(),
        "ave_age": q.AVE_AGE_BORROWER.groupby("YEAR").mean(),
        "quarters": q.TOT_ORIG.groupby("YEAR").count(),
    })
    pop = pd.read_csv(POP, index_col=0)["25 to 34"]           # thousands
    a["young_loans_per_1k"] = 1000 * a.young_loans_k / pop.reindex(a.index)
    return a[a.quarters == 4]


def compare(a: pd.DataFrame):
    delay = pd.read_csv(OUT / "delay_index.csv", index_col=0)["housing"]
    from delay import burden_annual
    burden = burden_annual()
    x = pd.concat([a[["young_loans_per_1k", "pct_below_good", "ave_score", "pct_low_down"]],
                   burden, delay.rename("housing_delay")], axis=1).dropna()
    print(f"\nLevels, {x.index.min()}-{x.index.max()} (n={len(x)}): correlation with housing delay")
    print(x.corr()["housing_delay"].drop("housing_delay").round(2).to_string())
    dx = x.diff()
    print("\nYear-to-year changes: driver at t vs housing delay at t+k")
    for col in ("young_loans_per_1k", "pct_below_good", "ave_score", "pct_low_down", "ln_burden"):
        cells = []
        for k in range(0, 4):
            p = pd.concat([dx[col], dx["housing_delay"].shift(-k)], axis=1).dropna()
            cells.append(f"lead {k}: {p.corr().iloc[0, 1]:+.2f}")
        print(f"  {col:20} " + "   ".join(cells))
    # Joint: access and burden together on changes, same year and one-year lead.
    import statsmodels.api as sm
    for k in (0, 1):
        y = dx["housing_delay"].shift(-k)
        X = dx[["young_loans_per_1k", "ln_burden"]]
        m = pd.concat([y.rename("y"), X], axis=1).dropna()
        z = (m - m.mean()) / m.std()
        fit = sm.OLS(z["y"], sm.add_constant(z[["young_loans_per_1k", "ln_burden"]])).fit(
            cov_type="HAC", cov_kwds={"maxlags": 2})
        print(f"\n  Joint (standardized changes, delay {k} yr later, n={len(m)}): "
              f"young loans {fit.params['young_loans_per_1k']:+.2f} (t={fit.tvalues['young_loans_per_1k']:+.1f}), "
              f"burden {fit.params['ln_burden']:+.2f} (t={fit.tvalues['ln_burden']:+.1f}), R2={fit.rsquared:.2f}")
    return x


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:7.1f}")
    a = access()
    OUT.mkdir(exist_ok=True)
    a.to_csv(OUT / "credit_access.csv")
    print("Young-buyer credit access, home-purchase mortgages (FHFA NMDB):")
    print(a[["loans_k", "young_loans_k", "young_loans_per_1k", "pct_young", "pct_fthb",
             "pct_below_good", "ave_score", "pct_low_down", "ave_age"]].to_string())
    x = compare(a)
    chart(a, x)


def chart(a, x):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(1, 2, figsize=(15, 5))
    a1 = ax[0]
    a1.plot(a.index, a.young_loans_per_1k, "o-", label="purchase loans to under-35s per 1,000 aged 25-34")
    a1.set_ylabel("loans per 1,000")
    a2 = a1.twinx()
    a2.plot(a.index, a.pct_below_good, "s-", color="tab:red", label="% borrowers below 'good' credit")
    h1, l1 = a1.get_legend_handles_labels()
    h2, l2 = a2.get_legend_handles_labels()
    a1.legend(h1 + h2, l1 + l2, fontsize=8, loc="upper right")
    a1.set_title("Young buyers' access to mortgage credit")
    b1 = ax[1]
    b1.plot(x.index, x.housing_delay, "k-o", ms=3, lw=2, label="housing delay index")
    b1.set_ylabel("std devs")
    b2 = b1.twinx()
    b2.plot(x.index, x.young_loans_per_1k, color="tab:blue", label="young loans per 1,000 (right)")
    b2.invert_yaxis()
    h1, l1 = b1.get_legend_handles_labels()
    h2, l2 = b2.get_legend_handles_labels()
    b1.legend(h1 + h2, l1 + l2, fontsize=8, loc="upper left")
    b1.set_title("Delay vs young-buyer access (access axis inverted)")
    fig.tight_layout()
    path = OUT / "credit.png"
    fig.savefig(path, dpi=110)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
