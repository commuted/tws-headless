"""
cohort.py: can this generation buy a house at the same age as earlier ones?

Census Housing Vacancy Survey, annual Table 17: homeownership rate for the
United States by 5-year age of householder, 1982-2025. (Rate = share of
HOUSEHOLDS headed by someone that age who own; people living with parents
or sharing are not households, which flatters the young when fewer of them
can form a household at all.)

Cohort view: a householder aged 25-29 in survey year Y was born around
Y - 27. Following each birth year through the age groups gives a
generation's ownership at each age, so generations are compared at the
SAME age rather than in the same calendar year.

Outputs (out/):
  cohort_rates.csv        survey year x age group
  cohort_by_birth.csv     birth year x age group
  cohort_ownership.png    period view, cohort curves, age to reach 50%

2020 caveat: pandemic collection problems inflated 2020 rates (Census flags
Q2-Q3 2020); they are kept but marked.

Run from this directory:  python cohort.py
"""
import re
from pathlib import Path

import numpy as np
import pandas as pd

OUT = Path(__file__).parent / "out"
SRC = Path(__file__).parent / "data" / "census" / "ann25t_17.xlsx"
AGES = {"Less than 25": 22, "25 to 29": 27, "30 to 34": 32, "35 to 39": 37,
        "40 to 44": 42, "45 to 49": 47, "50 to 54": 52, "55 to 59": 57,
        "60 to 64": 62, "65 to 69": 67, "70 to 74": 72}


def load() -> pd.DataFrame:
    """Survey year x 5-year age group, US total section only."""
    x = pd.read_excel(SRC, header=None)
    stop = next(i for i in range(x.shape[0]) if "Continued" in str(x.iloc[i, 0]))
    # Header cells mix numbers and text: 1986, '1993r1', '2002r2', '2025*'.
    # A year appearing twice (1993, 2002) comes back revised to the next
    # census's population weights; the revised column is the one continuous
    # with later years, so it overwrites the original.
    year_re = re.compile(r"^(\d{4})(?:\.0)?(r\d)?\*?$")
    years, in_us, rows = None, False, {}
    for i in range(stop):
        label = str(x.iloc[i, 0])
        vals = x.iloc[i, 1:].tolist()
        if label == "nan":
            cells = [year_re.match(str(v).strip().strip("'")) for v in vals]
            if sum(c is not None for c in cells) >= 2:
                years = [int(c.group(1)) if c else None for c in cells]
                in_us = False
                continue
        if label.startswith("United States, total"):
            in_us = True
            continue
        if not in_us or years is None:
            continue
        m = re.search(r"(Less than 25|\d\d to \d\d) years", label)
        if not m or m.group(1) not in AGES or label.startswith("…"):
            continue
        for y, v in zip(years, vals):
            if y is not None and not pd.isna(v):
                rows.setdefault(y, {})[m.group(1)] = float(v)
    df = pd.DataFrame(rows).T.sort_index()
    return df[[a for a in AGES if a in df.columns]]


def by_birth_year(rates: pd.DataFrame) -> pd.DataFrame:
    """Birth year (centre of the 5-year band) x age group."""
    out = {}
    for age, mid in AGES.items():
        if age not in rates:
            continue
        s = rates[age].copy()
        s.index = s.index - mid
        out[age] = s
    return pd.DataFrame(out).sort_index()


def age_to_reach(row: pd.Series, level: float) -> float:
    """Age at which a cohort's ownership first reaches `level` (interpolated)."""
    pts = [(AGES[a], v) for a, v in row.items() if not pd.isna(v)]
    for (a0, v0), (a1, v1) in zip(pts, pts[1:]):
        if v0 < level <= v1:
            return a0 + (level - v0) * (a1 - a0) / (v1 - v0)
    return np.nan


def chart(rates: pd.DataFrame, birth: pd.DataFrame, reach: pd.Series) -> Path:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(1, 3, figsize=(17, 5.2))

    a = ax[0]
    for age in ("25 to 29", "30 to 34", "35 to 39", "45 to 49", "65 to 69"):
        a.plot(rates.index, rates[age], label=age)
    a.axvspan(2019.5, 2020.5, color="grey", alpha=0.2, label="2020 (inflated)")
    a.set_title("Homeownership rate by age, survey year")
    a.set_ylabel("% of householders who own")
    a.legend(fontsize=8)

    a = ax[1]
    for b in (1955, 1960, 1965, 1970, 1975, 1980, 1985, 1990, 1995):
        if b in birth.index:
            row = birth.loc[b].dropna()
            a.plot([AGES[k] for k in row.index], row.values, marker="o", ms=3,
                   label=f"born ~{b}")
    a.set_xlim(20, 60)
    a.set_title("Same age, different generations (birth cohorts)")
    a.set_xlabel("age")
    a.legend(fontsize=8)

    a = ax[2]
    r = reach.dropna()
    a.plot(r.index, r.values, marker="o", ms=3)
    a.set_title("Age at which each birth cohort reached 50% ownership")
    a.set_xlabel("birth year")
    a.set_ylabel("age")

    fig.tight_layout()
    path = OUT / "cohort_ownership.png"
    fig.savefig(path, dpi=110)
    return path


def main():
    pd.set_option("display.width", 160)
    pd.set_option("display.float_format", lambda v: f"{v:6.1f}")
    OUT.mkdir(exist_ok=True)
    rates = load()
    birth = by_birth_year(rates)
    reach = birth.apply(lambda r: age_to_reach(r, 50.0), axis=1)

    print(f"Survey years {rates.index[0]}-{rates.index[-1]}, age groups: {list(rates.columns)}\n")
    pick = [y for y in (1982, 1990, 2000, 2006, 2012, 2019, 2022, 2025) if y in rates.index]
    print("Survey-year view (% of householders who own):")
    print(rates.loc[pick, ["Less than 25", "25 to 29", "30 to 34", "35 to 39", "40 to 44"]].to_string())

    print("\nSame age, by birth cohort (rows: birth year; '-' not yet observed):")
    cols = ["25 to 29", "30 to 34", "35 to 39", "40 to 44", "45 to 49"]
    show = birth.loc[[b for b in range(1955, 2000, 5) if b in birth.index], cols]
    print(show.to_string(na_rep="     -"))

    print("\nAge at which a birth cohort reached 50% ownership:")
    print(reach.loc[[b for b in range(1955, 2000, 5) if b in reach.index]].to_string(na_rep="not yet"))

    rates.to_csv(OUT / "cohort_rates.csv")
    birth.to_csv(OUT / "cohort_by_birth.csv")
    print(f"\nchart: {chart(rates, birth, reach)}")


if __name__ == "__main__":
    main()
