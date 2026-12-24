"""
first_birth.py: age at first birth over time, by income.

Two sources:

A. ACS PUMS, yearly 2006-2024 (no 2020): a PROXY. A woman 15-50 who gave
   birth in the past 12 months (FER=1) and has exactly one own child in the
   household (NOC=1) has, in all likelihood, just had her first child; her
   age now is her age at that birth (within a year). Only women who are the
   householder or the householder's spouse carry NOC, so mothers living with
   their parents or as an unmarried partner are missed: that skews the
   proxy older, especially for the young and the poor. Treat its LEVEL with
   care and its TREND and GRADIENT as the signal.

B. CPS June Fertility Supplement, every second year 2012-2024: the DIRECT
   answer (PTSAYFC, age at first birth), asked of mothers up to 50. Grouped
   by the mother's own birth year, it shows how first-birth timing moved
   across generations; family income is measured at the survey, not at the
   birth.

Income (A): household income minus the mother's own earnings (her earnings
fall around a birth, which would push new mothers down the scale), divided
by sqrt(adults) where adults = persons - related children. 2024 dollars.
Split married / not married: without a partner the income left after
removing hers is often near zero, which would put almost every single mother
in the bottom group.

Key: ~/.config/census_api_key, never printed.
Run from this directory:  python first_birth.py
"""
import json
import time
import urllib.request
from pathlib import Path

import numpy as np
import pandas as pd

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
ACS = HERE / "data" / "acs"
CPS = HERE / "data" / "cps_fert"
YEARS = list(range(2006, 2020)) + [2021, 2022, 2023, 2024]
GROUPS = [(-np.inf, 25_000), (25_000, 50_000), (50_000, 75_000), (75_000, 100_000),
          (100_000, 150_000), (150_000, 250_000), (250_000, np.inf)]
GLABELS = ["<25k", "25-50k", "50-75k", "75-100k", "100-150k", "150-250k", "250k+"]


def key() -> str:
    return (Path.home() / ".config" / "census_api_key").read_text().strip()


def rel_spec(year: int):
    if year >= 2019:
        return "RELSHIPP=20:21"
    if year >= 2010:
        return "RELP=0:1"
    return "REL=0:1"


def acs_year(year: int) -> pd.DataFrame:
    path = ACS / f"firstbirth_{year}.csv"
    if path.exists():
        return pd.read_csv(path)
    adj = "ADJINC" if year >= 2008 else "ADJUST"
    url = (f"https://api.census.gov/data/{year}/acs/acs1/pums?get=AGEP,HINCP,PERNP,NOC,NRC,NP,"
           f"PWGTP,{adj},MAR&SEX=2&AGEP=15:50&FER=1&{rel_spec(year)}&key={key()}")
    for attempt in range(4):
        try:
            with urllib.request.urlopen(url, timeout=600) as r:
                rows = json.load(r)
            break
        except Exception as e:                    # never echo the URL (it holds the key)
            if attempt == 3:
                raise RuntimeError(f"{year}: download failed: {type(e).__name__}") from None
            time.sleep(10 * (attempt + 1))
    df = pd.DataFrame(rows[1:], columns=rows[0]).iloc[:, :9]
    df.columns = ["age", "hincp", "pernp", "noc", "nrc", "np", "w", "adj", "mar"]
    df = df.apply(pd.to_numeric, errors="coerce")
    df.insert(0, "year", year)
    ACS.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False)
    return df


def acs_first_births(cpi: pd.Series) -> pd.DataFrame:
    parts = []
    for y in YEARS:
        d = acs_year(y)
        d = d[(d.noc == 1) & (d.hincp > -60000)].copy()
        adj = d.adj / 1e6 if d.adj.max() > 100 else d.adj
        inc_ex = (d.hincp - d.pernp.fillna(0)) * adj * cpi[2024] / cpi[y]
        adults = np.maximum(1, d.np - d.nrc.fillna(0))
        d["inc"] = inc_ex / np.sqrt(adults)
        d["group"] = pd.cut(d.inc, [g[0] for g in GROUPS] + [np.inf], labels=GLABELS, right=False)
        d["married"] = np.where(d.mar == 1, "married", "not married")
        parts.append(d)
    return pd.concat(parts, ignore_index=True)


def wmean(x: pd.DataFrame, col: str = "age") -> float:
    return np.average(x[col], weights=x.w) if len(x) and x.w.sum() > 0 else np.nan


def acs_tables(d: pd.DataFrame):
    overall = d.groupby("year").apply(wmean, include_groups=False).rename("all first-time mothers")
    mar = d.groupby(["year", "married"]).apply(wmean, include_groups=False).unstack()
    married = d[d.married == "married"]
    by_inc = married.groupby(["year", "group"], observed=False).apply(wmean, include_groups=False).unstack()
    n_inc = married.groupby(["year", "group"], observed=False).size().unstack()
    share_30 = d.groupby("year").apply(
        lambda x: 100 * np.average(x.age >= 30, weights=x.w), include_groups=False).rename("% aged 30+")
    return overall, mar, by_inc, n_inc, share_30


def cps_cohorts(cpi: pd.Series) -> pd.DataFrame:
    """Direct age at first birth, mothers 40-50, grouped by the mother's
    birth year and by family income (2024 $) at the survey."""
    from cps_ceb import GROUPS as CG, bracket_bounds, wave_vars
    rows = []
    for y in range(2012, 2025, 2):
        path = CPS / f"women40_50_{y}.csv"
        if not path.exists():
            continue
        d = pd.read_csv(path)
        if "age_first_birth" not in d:
            continue
        v = wave_vars(y)
        bounds = {int(k): bracket_bounds(l) for k, l in v["inc_labels"].items()
                  if k.lstrip("-").isdigit() and int(k) > 0}
        f = cpi[2024] / cpi[y]
        d = d[(d.age_first_birth > 10) & (d.age_first_birth < 50) & (d.w > 0) & (d.inc_code > 0)].copy()
        lo = d.inc_code.map(lambda c: bounds.get(int(c), (np.nan, np.nan))[0] * f)
        hi = d.inc_code.map(lambda c: bounds.get(int(c), (np.nan, np.nan))[1] * f)
        mid = np.where(np.isfinite(hi), (lo + hi) / 2, np.maximum(lo, 150_000))
        d["group"] = pd.cut(mid, [0, 50_000, 100_000, 150_000, np.inf],
                            labels=["<50k", "50-100k", "100-150k", "150k+"], right=False)
        d["cohort"] = y - d.age
        rows.append(d[["cohort", "group", "age_first_birth", "w"]])
    c = pd.concat(rows, ignore_index=True)
    c["cohort5"] = (c.cohort // 5) * 5
    t = c.groupby(["cohort5", "group"], observed=False).apply(
        lambda x: np.average(x.age_first_birth, weights=x.w) if len(x) > 30 else np.nan,
        include_groups=False).unstack()
    t["all"] = c.groupby("cohort5").apply(
        lambda x: np.average(x.age_first_birth, weights=x.w), include_groups=False)
    t["n"] = c.groupby("cohort5").size()
    t.index = [f"born {a}-{a+4}" for a in t.index]
    return t


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:6.2f}")
    cpi = fetch("CPIAUCSL")
    cpi = cpi.groupby(cpi.index.year).mean()
    d = acs_first_births(cpi)
    overall, mar, by_inc, n_inc, share_30 = acs_tables(d)

    print("A. ACS proxy: age of women who just had their first child (householder/spouse)\n")
    print(pd.concat([overall, share_30, mar], axis=1).to_string())
    print("\nMarried first-time mothers, by income (excl. her earnings, per adult, 2024 $):")
    print(by_inc.to_string())
    print("\nSample sizes (married, unweighted):")
    print(n_inc.loc[[2006, 2015, 2024]].to_string())
    first = by_inc.loc[2006:2008].mean()
    last = by_inc.loc[2022:2024].mean()
    print("\nChange 2006-08 -> 2022-24 (years of age):")
    print((last - first).round(2).to_string())

    c = cps_cohorts(cpi)
    print("\nB. CPS direct: age at first birth, mothers 40-50, by own birth year and income:")
    print(c.to_string())

    OUT.mkdir(exist_ok=True)
    by_inc.to_csv(OUT / "first_birth_acs_by_income.csv")
    c.to_csv(OUT / "first_birth_cps_cohorts.csv")
    chart(by_inc, overall, mar, c)


def chart(by_inc, overall, mar, c):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(1, 3, figsize=(18, 5))
    a = ax[0]
    for g in by_inc.columns:
        a.plot(by_inc.index, by_inc[g], marker="o", ms=3, label=g)
    a.set_title("Age at first birth (ACS proxy), married, by income")
    a.legend(fontsize=7, title="income excl. mother, per adult", title_fontsize=7)
    a = ax[1]
    a.plot(overall.index, overall, "k-o", ms=3, label="all")
    for col in mar.columns:
        a.plot(mar.index, mar[col], marker="o", ms=3, label=col)
    a.set_title("Age at first birth (ACS proxy), all first-time mothers")
    a.legend(fontsize=8)
    a = ax[2]
    cc = c.drop(columns=["n"])
    x = np.arange(len(cc.index))
    for g in cc.columns:
        a.plot(x, cc[g], marker="o", ms=3, label=g, lw=2.5 if g == "all" else 1.2)
    a.set_xticks(x, cc.index, rotation=30, fontsize=7)
    a.set_title("Age at first birth (CPS direct), by mother's birth year")
    a.legend(fontsize=7)
    fig.tight_layout()
    path = OUT / "first_birth.png"
    fig.savefig(path, dpi=110)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
