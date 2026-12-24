"""
fert_income.py: births by household income, every year (ACS PUMS).

Ron's earlier finding (census analysis): a small spike in fertility at the
lowest incomes, contradicting public wisdom, and a rise above six figures.
The ACS asks every woman 15-50 whether she gave birth in the past 12
months (FER), every year since 2005, alongside household income (HINCP).

Per year: women 15-50 not in group quarters, weighted by PWGTP. Income goes
to that year's dollars with the survey's adjustment factor (ADJINC; ADJUST
before 2008; scaled by 1e6 until 2012), then to 2024 dollars with CPI-U.
Each year is reduced to weighted counts by single year of age x income bin
and the raw download is deleted.

Rates are births per 1,000 women. "Age-standardized" re-weights every
income bin to one fixed age mix (all years pooled), so an income bin full
of 30-year-olds is not credited with higher fertility just for its age.

Caveats, both relevant to the low-income spike:
  * Household income: a young woman living with her parents carries their
    income.
  * Same 12 months: a birth can lower the mother's own earnings in the very
    year it is measured, pushing births toward lower incomes. Household
    income (partner included) dampens this but does not remove it.

Key: read from ~/.config/census_api_key, never printed or logged.
Run from this directory:  python fert_income.py [--download]
"""
import json
import sys
import time
import urllib.request
from pathlib import Path

import numpy as np
import pandas as pd

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
ACS = HERE / "data" / "acs"
YEARS = list(range(2006, 2020)) + [2021, 2022, 2023, 2024]
EDGES = [-np.inf, 1] + list(range(10_000, 200_001, 10_000)) + [250_000, 300_000, 400_000, 500_000, np.inf]
GQ = -60000
# The group-quarters "N/A" code is not the same every year (checked on the
# raw data: dorm-heavy samples of 19-year-olds): 2007 uses -59999, 2016 -6000.
GQ_BY_YEAR = {2007: -59999, 2016: -6000}


def labels():
    out = ["<= 0"]
    for lo, hi in zip(EDGES[1:-1], EDGES[2:]):
        out.append(f"{int(lo/1000)}k-{int(hi/1000)}k" if np.isfinite(hi) else f"{int(lo/1000)}k+")
    out[1] = "0-10k"
    return out


LABELS = labels()


def key() -> str:
    return (Path.home() / ".config" / "census_api_key").read_text().strip()


def download(year: int) -> pd.DataFrame:
    adj = "ADJINC" if year >= 2008 else "ADJUST"
    url = (f"https://api.census.gov/data/{year}/acs/acs1/pums?"
           f"get=FER,HINCP,PWGTP,AGEP,{adj}&SEX=2&AGEP=15:50&key={key()}")
    for attempt in range(4):
        try:
            with urllib.request.urlopen(url, timeout=600) as r:
                rows = json.load(r)
            break
        except Exception as e:                  # never echo the URL (it holds the key)
            if attempt == 3:
                raise RuntimeError(f"{year}: download failed: {type(e).__name__}") from None
            time.sleep(10 * (attempt + 1))
    head = rows[0]
    df = pd.DataFrame(rows[1:], columns=head).iloc[:, :5]
    df.columns = ["FER", "HINCP", "PWGTP", "AGEP", "ADJ"]
    return df.astype(float)


def reduce(year: int, raw: pd.DataFrame, cpi: pd.Series) -> pd.DataFrame:
    gq = raw["HINCP"] == GQ_BY_YEAR.get(year, GQ)
    d = raw[~gq & raw["FER"].isin([1, 2])].copy()
    adj = d["ADJ"] / 1e6 if d["ADJ"].max() > 100 else d["ADJ"]
    d["inc"] = d["HINCP"] * adj * (cpi[2024] / cpi[year])
    d["bin"] = pd.cut(d["inc"], EDGES, labels=LABELS, right=False)
    d["birth_w"] = np.where(d["FER"] == 1, d["PWGTP"], 0.0)
    g = d.groupby(["AGEP", "bin"], observed=False).agg(
        women=("PWGTP", "sum"), births=("birth_w", "sum"), n=("PWGTP", "size")).reset_index()
    g.insert(0, "year", year)
    g.attrs["gq_share"] = raw.loc[gq, "PWGTP"].sum() / raw["PWGTP"].sum()
    return g


def collect(force: bool = False) -> pd.DataFrame:
    ACS.mkdir(parents=True, exist_ok=True)
    cpi = fetch("CPIAUCSL")
    cpi = cpi.groupby(cpi.index.year).mean()
    parts = []
    for y in YEARS:
        path = ACS / f"agg_{y}.csv"
        if force or not path.exists():
            t0 = time.time()
            raw = download(y)
            g = reduce(y, raw, cpi)
            g.to_csv(path, index=False)
            print(f"  {y}: {len(raw):,} women 15-50, group quarters {g.attrs['gq_share']:.1%}, "
                  f"{time.time()-t0:.0f}s", flush=True)
        parts.append(pd.read_csv(path))
    return pd.concat(parts, ignore_index=True)


def rates(agg: pd.DataFrame, std_ages: pd.Series, ages=(15, 50)) -> pd.DataFrame:
    """Per year x income bin: crude and age-standardized births per 1,000 women."""
    a = agg[(agg.AGEP >= ages[0]) & (agg.AGEP <= ages[1])]
    w = std_ages.loc[ages[0]:ages[1]]
    w = w / w.sum()
    out = []
    for (y, b), g in a.groupby(["year", "bin"], sort=False):
        g = g.set_index("AGEP")
        crude = 1000 * g.births.sum() / g.women.sum() if g.women.sum() else np.nan
        r_age = (g.births / g.women.replace(0, np.nan)).reindex(w.index)
        ok = r_age.notna()
        std = 1000 * (r_age[ok] * w[ok]).sum() / w[ok].sum() if ok.any() else np.nan
        out.append({"year": y, "bin": b, "crude": crude, "std": std,
                    "women_m": g.women.sum() / 1e6, "n": g.n.sum()})
    r = pd.DataFrame(out)
    r["bin"] = pd.Categorical(r["bin"], LABELS, ordered=True)
    return r.sort_values(["year", "bin"])


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:6.1f}")
    agg = collect(force="--download" in sys.argv)
    std_ages = agg.groupby("AGEP").women.sum()

    r_all = rates(agg, std_ages)
    r_prime = rates(agg, std_ages, ages=(25, 39))
    OUT.mkdir(exist_ok=True)
    r_all.to_csv(OUT / "fert_income_rates.csv", index=False)
    r_prime.to_csv(OUT / "fert_income_rates_25_39.csv", index=False)

    pooled = agg.groupby("bin").agg(women=("women", "sum"), births=("births", "sum"), n=("n", "sum"))
    pooled = pooled.reindex(LABELS)
    print("\nPooled 2006-2024, all ages 15-50 (2024 dollars):")
    tab = pd.DataFrame({
        "crude": 1000 * pooled.births / pooled.women,
        "age-std": r_all.groupby("bin", observed=True)["std"].mean(),
        "age-std 25-39": r_prime.groupby("bin", observed=True)["std"].mean(),
        "share of women %": 100 * pooled.women / pooled.women.sum(),
        "sample n (k)": pooled.n / 1000,
    })
    print(tab.to_string())

    wide = r_all.pivot(index="year", columns="bin", values="std")
    print("\nAge-standardized births per 1,000 women, by year (selected bins):")
    cols = ["<= 0", "0-10k", "10k-20k", "20k-30k", "40k-50k", "60k-70k", "90k-100k",
            "100k-110k", "140k-150k", "190k-200k", "250k-300k", "300k-400k", "500k+"]
    print(wide[[c for c in cols if c in wide.columns]].to_string())
    chart(wide, tab)


def chart(wide: pd.DataFrame, tab: pd.DataFrame):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(1, 2, figsize=(17, 5.5))
    x = np.arange(len(LABELS))
    a = ax[0]
    a.plot(x, tab["crude"], "o-", label="crude, ages 15-50")
    a.plot(x, tab["age-std"], "o-", label="age-standardized, 15-50")
    a.plot(x, tab["age-std 25-39"], "o-", label="age-standardized, 25-39")
    a.set_xticks(x, LABELS, rotation=70, fontsize=7)
    a.set_title("Births per 1,000 women by household income (2024 $), 2006-2024 pooled")
    a.legend(fontsize=8)
    a = ax[1]
    im = a.imshow(wide.reindex(columns=LABELS).values, aspect="auto", cmap="viridis")
    a.set_xticks(x, LABELS, rotation=70, fontsize=7)
    a.set_yticks(range(len(wide.index)), wide.index, fontsize=7)
    a.set_title("Age-standardized births per 1,000 women, by year and income")
    fig.colorbar(im, ax=a)
    fig.tight_layout()
    path = OUT / "fert_income.png"
    fig.savefig(path, dpi=110)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
