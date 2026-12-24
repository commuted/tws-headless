"""
per_person.py: homeownership per PERSON, not per household.

The Census homeownership rate is owners / households of that age. Someone
living with parents or sharing is not a household, so when the young cannot
form households the rate leaves them out and flatters them. The per-person
rate counts everyone:

    owner rate per person  = owner households / population of that age
                           = headship rate x homeownership rate
    headship rate          = households / population of that age

(One householder per household: a married couple counts once, so the level
also moves with marriage. The comparison over time is what matters.)

Sources:
  households   Census HVS Table 15 (histtab15.xlsx): total and owner
               households by 5-year age of householder, 1982-2025.
  population   BLS CPS population level, 10-year groups, annual average of
               monthly values (data/bls/population_by_age.csv, from the BLS
               API: LNU00000089 25-34, LNU00000091 35-44, LNU00000093 45-54).
Both come from the Current Population Survey, so they share one population
base. The 5-year household counts are summed to the 10-year groups.

Run from this directory:  python per_person.py
"""
import re
from pathlib import Path

import numpy as np
import pandas as pd

from cohort import load as load_rates

HERE = Path(__file__).parent
OUT = HERE / "out"
SRC = HERE / "data" / "census" / "histtab15.xlsx"
POP = HERE / "data" / "bls" / "population_by_age.csv"
BANDS = {"25 to 34": ("25 to 29", "30 to 34"), "35 to 44": ("35 to 39", "40 to 44"),
         "45 to 54": ("45 to 49", "50 to 54")}
YEAR_RE = re.compile(r"^(\d{4})(?:\.0)?(r\d)?\*?$")
AGE_RE = re.compile(r"(Less than 25|\d\d to \d\d) years")


def load_households() -> pd.DataFrame:
    """Rows: year. Columns: (age group, 'total'|'owner'), thousands. US total only."""
    x = pd.read_excel(SRC, header=None)
    cols, in_us, out = None, False, {}
    for i in range(x.shape[0]):
        label = str(x.iloc[i, 0])
        if label.startswith("Age of Householder"):
            # Years sit over the Total column; Owner is the next column.
            cols = {}
            for j in range(1, x.shape[1]):
                m = YEAR_RE.match(str(x.iloc[i, j]).strip().strip("'"))
                if m:
                    cols[int(m.group(1))] = j      # a revised duplicate overwrites
            in_us = False
            continue
        if cols is None:
            continue
        if label.startswith("United States, total"):
            in_us = True
            continue
        if not in_us:
            continue
        m = AGE_RE.search(label)
        if not m:
            if label != "nan":
                in_us = False                       # next section (family status)
            continue
        age = m.group(1)
        for year, j in cols.items():
            tot, own = x.iloc[i, j], x.iloc[i, j + 1]
            if not pd.isna(tot) and not pd.isna(own):
                out.setdefault(year, {})[(age, "total")] = float(tot)
                out.setdefault(year, {})[(age, "owner")] = float(own)
    df = pd.DataFrame(out).T.sort_index()
    df.columns = pd.MultiIndex.from_tuples(df.columns)
    return df


def main():
    pd.set_option("display.width", 160)
    pd.set_option("display.float_format", lambda v: f"{v:6.1f}")
    hh = load_households()
    pop = pd.read_csv(POP, index_col=0)

    # Cross-check: owner / total households must reproduce Table 17's rates.
    rates = load_rates()
    chk = pd.DataFrame({a: 100 * hh[(a, "owner")] / hh[(a, "total")] for a in ("25 to 29", "30 to 34")})
    diff = (chk - rates[["25 to 29", "30 to 34"]]).abs().max().max()
    print(f"Cross-check vs Table 17: max |difference| = {diff:.2f} points "
          f"over {len(chk.dropna())} years\n")

    res = {}
    for band, parts in BANDS.items():
        tot = sum(hh[(p, "total")] for p in parts)
        own = sum(hh[(p, "owner")] for p in parts)
        res[(band, "per household")] = 100 * own / tot
        res[(band, "headship")] = 100 * tot / pop[band]
        res[(band, "per person")] = 100 * own / pop[band]
    res = pd.DataFrame(res).dropna()
    res.columns = pd.MultiIndex.from_tuples(res.columns)
    OUT.mkdir(exist_ok=True)
    res.to_csv(OUT / "per_person.csv")

    pick = [y for y in (1982, 1990, 2000, 2006, 2012, 2016, 2019, 2022, 2025) if y in res.index]
    for band in BANDS:
        print(f"Age {band}  (%):")
        print(res.loc[pick, band].to_string())
        print()

    # Cohort, 10-year bands: aged 25-34 in year Y, 35-44 in Y+10, 45-54 in Y+20.
    print("Cohorts per PERSON (owner households / population), 10-year bands:")
    rows = {}
    for y in range(1982, 2026, 5):
        b = y - 30                     # birth-year centre of the 25-34 band
        r = {}
        for k, band in enumerate(BANDS):
            yy = y + 10 * k
            if yy in res.index:
                r[f"at {band}"] = res.loc[yy, (band, "per person")]
        rows[f"born ~{b}"] = r
    print(pd.DataFrame(rows).T.to_string(na_rep="     -"))

    chart(res)


def chart(res: pd.DataFrame):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(1, 3, figsize=(17, 5))
    for k, band in enumerate(BANDS):
        a = ax[k]
        for col, st in (("per household", "-"), ("per person", "-"), ("headship", "--")):
            a.plot(res.index, res[(band, col)], st, label=col)
        a.axvspan(2019.5, 2020.5, color="grey", alpha=0.2)
        a.set_title(f"Age {band}: owning per household vs per person, %")
        a.legend(fontsize=8)
    fig.tight_layout()
    path = OUT / "per_person.png"
    fig.savefig(path, dpi=110)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
