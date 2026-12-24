"""
wealth.py: real wealth PER HOUSEHOLD by group, the direct pauperization
measure (Fed Distributional Financial Accounts, quarterly 1989-).

Each DFA group is a fixed share of households; the detail files give each
group's household count, so dividing gives wealth per household exactly.
Everything is in 2024 dollars (CPI-U). A group whose real net worth per
household falls is getting poorer in absolute terms, whatever the shares do.

Groups:
  by wealth   TopPt1 (top 0.1%), RemainingTop1 (next 0.9%), Next9, Next40,
              Bottom50                       dfa-networth-levels-detail.csv
  by income   pct00to20 ... pct80to99, pct99to100  dfa-income-levels-detail.csv
  by age      ageunder40 ... age70plus           dfa-age-levels-detail.csv

Also: the real wealth needed to enter each wealth group (Minimum Wealth
Cutoff; published only for Survey of Consumer Finances years, Q3 every
three years), and the bottom 50%'s balance sheet: liabilities against assets,
and how much of its assets are consumer durables (cars, furniture:
depreciating, maintenance wealth) rather than financial assets or homes.

Run from this directory:  python wealth.py
"""
from pathlib import Path

import numpy as np
import pandas as pd

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
DFA = HERE / "data" / "dfa"
ORDER = {"wealth": ["Bottom50", "Next40", "Next9", "RemainingTop1", "TopPt1"],
         "income": ["pct00to20", "pct20to40", "pct40to60", "pct60to80", "pct80to99", "pct99to100"],
         "age": ["ageunder40", "age40to54", "age55to69", "age70plus"]}
FILES = {"wealth": "dfa-networth-levels-detail.csv", "income": "dfa-income-levels-detail.csv",
         "age": "dfa-age-levels-detail.csv"}


def cpi_q() -> pd.Series:
    c = fetch("CPIAUCSL").resample("QS").mean()
    c.index = c.index.to_period("Q")
    return c.loc["2024"].mean() / c                     # multiply nominal -> 2024 $


def load(kind: str) -> pd.DataFrame:
    d = pd.read_csv(DFA / FILES[kind])
    d["q"] = pd.PeriodIndex(d["Date"].str.replace(":", ""), freq="Q")
    f = cpi_q()
    d["defl"] = d["q"].map(f)
    hh = d["Household count"]
    money = [c for c in d.columns if c not in ("Date", "Category", "q", "defl", "Household count",
                                               "Minimum Wealth Cutoff")]
    for c in money:                                      # $ millions -> real $ per household
        d[c] = d[c] * 1e6 / hh * d["defl"]
    if "Minimum Wealth Cutoff" in d:
        d["cutoff_real"] = d["Minimum Wealth Cutoff"] * d["defl"]
    return d


def per_household(d: pd.DataFrame, col: str, kind: str) -> pd.DataFrame:
    p = d.pivot(index="q", columns="Category", values=col)
    return p[[c for c in ORDER[kind] if c in p.columns]]


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:12,.0f}")
    OUT.mkdir(exist_ok=True)
    w = load("wealth")
    nw = per_household(w, "Net worth", "wealth")
    nw.to_csv(OUT / "wealth_per_household.csv")
    pick = [p for p in nw.index if p.quarter == 4 and p.year in (1989, 1995, 2000, 2007, 2010, 2016, 2019, 2022)]
    pick.append(nw.index[-1])
    print("Real net worth per household, 2024 $, by WEALTH group:")
    print(nw.loc[pick].to_string())
    g = nw.loc[pick[-1]] / nw.loc[pick[0]]
    yrs = pick[-1].year - pick[0].year + (pick[-1].quarter - pick[0].quarter) / 4
    print("\nReal growth per year since 1989Q4:",
          "  ".join(f"{k} {100*(v**(1/yrs)-1):+.1f}%" for k, v in g.items()))

    cut = w.pivot(index="q", columns="Category", values="cutoff_real")
    # Published only for Survey of Consumer Finances years (Q3, every 3 years).
    cut = cut.dropna(how="all")
    print("\nReal wealth needed to ENTER each group (minimum cutoff, 2024 $; SCF years only):")
    print(cut[[c for c in ORDER["wealth"] if c in cut.columns and cut[c].notna().any()]].to_string())

    b = w[w.Category == "Bottom50"].set_index("q")
    bal = pd.DataFrame({
        "assets": b["Assets"], "liabilities": b["Liabilities"], "net worth": b["Net worth"],
        "real estate": b["Real estate"], "durables": b["Consumer durables"],
        "financial": b["Financial assets"], "home mortgages": b["Home mortgages"],
        "consumer credit": b["Consumer credit"],
    })
    bal["debt / assets %"] = 100 * bal["liabilities"] / bal["assets"]
    bal["durables / assets %"] = 100 * bal["durables"] / bal["assets"]
    print("\nBottom 50% balance sheet per household (real 2024 $):")
    print(bal.loc[pick].to_string())

    for kind in ("income", "age"):
        d = load(kind)
        p = per_household(d, "Net worth", kind)
        p.to_csv(OUT / f"wealth_per_household_by_{kind}.csv")
        pk = [x for x in pick if x in p.index]
        print(f"\nReal net worth per household by {kind.upper()} group:")
        print(p.loc[pk].to_string())
    chart(nw, bal, cut)


def chart(nw, bal, cut):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    t = nw.index.to_timestamp()
    fig, ax = plt.subplots(1, 3, figsize=(19, 5.3))
    a = ax[0]
    idx = 100 * nw / nw.iloc[0]
    for c in idx.columns:
        a.plot(t, idx[c], label=c)
    a.axhline(100, color="grey", lw=0.6)
    a.set_yscale("log")
    a.set_title("Real net worth per household, 1989Q3 = 100 (log)")
    a.legend(fontsize=8)
    a = ax[1]
    for c in ("net worth", "assets", "liabilities", "durables", "financial"):
        a.plot(t, bal[c] / 1000, label=c)
    a.axhline(0, color="grey", lw=0.6)
    a.set_title("Bottom 50%: balance sheet per household ($k, 2024 $)")
    a.legend(fontsize=8)
    a = ax[2]
    for c in ("Next40", "Next9", "RemainingTop1"):
        if c in cut.columns:
            a.plot(cut.index.to_timestamp(), cut[c] / 1000, "o-", label=f"to enter {c}")
    a.set_yscale("log")
    a.set_title("Real wealth needed to enter each group ($k, log)")
    a.legend(fontsize=8)
    fig.tight_layout()
    path = OUT / "wealth.png"
    fig.savefig(path, dpi=110)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
