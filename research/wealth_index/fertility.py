"""
fertility.py: births as an indicator of economic security.

Two questions:
  1. Do births fall after recessions? (Ron: in earlier centuries women had
     fewer children in hard times even without birth control.) Births follow
     conception by ~9 months, so a recession in year t should show up in the
     change from t to t+1.
  2. Does fertility move with the housing canary (per-person ownership at
     25-34) and with buying burden?

Series:
  GFR   births per 1,000 women 15-44, CDC/NCHS 1909-2018 (data.cdc.gov e6fc-ccez)
  CBR   births per 1,000 population, CDC 1909-2018, extended with World Bank
        via FRED (SPDYNCBRTINUSA) to 2024 after checking the overlap
  TFR   total fertility rate, World Bank via FRED (SPDYNTFRTINUSA), 1960-2024;
        fully age-standardized, so the baby-boom echo does not move it
  USREC NBER recession months (FRED), as the share of each year in recession

Run from this directory:  python fertility.py
"""
import json
from pathlib import Path

import numpy as np
import pandas as pd
import statsmodels.api as sm

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
CDC = HERE / "data" / "cdc" / "births_gfr.json"


def annual(s: pd.Series, how="mean") -> pd.Series:
    a = getattr(s.groupby(s.index.year), how)()
    a.index.name = "year"
    return a


def load() -> pd.DataFrame:
    c = pd.DataFrame(json.load(open(CDC)))
    c = c.astype({"year": int}).set_index("year").astype(float)
    df = pd.DataFrame({"gfr": c["general_fertility_rate"], "cbr_cdc": c["crude_birth_rate"],
                       "births": c["birth_number"]})
    cbr_wb = annual(fetch("SPDYNCBRTINUSA"))
    df = df.join(cbr_wb.rename("cbr_wb"), how="outer")
    df = df.join(annual(fetch("SPDYNTFRTINUSA")).rename("tfr"), how="outer")
    df = df.join(annual(fetch("USREC")).rename("recession"), how="outer")
    # Splice CBR: CDC through 2018, World Bank after, level-matched on the overlap.
    ov = df[["cbr_cdc", "cbr_wb"]].dropna()
    ratio = (ov["cbr_cdc"] / ov["cbr_wb"]).mean()
    df["cbr"] = df["cbr_cdc"].combine_first(df["cbr_wb"] * ratio)
    df.attrs["cbr_overlap"] = (len(ov), ratio, (ov["cbr_cdc"] - ov["cbr_wb"]).abs().max())
    return df.loc[1909:2024]


def recession_test(df: pd.DataFrame, col: str, start: int, end: int):
    """dln(col) from t to t+1, regressed on the share of year t in recession."""
    d = df.loc[start:end]
    y = np.log(d[col]).diff().shift(-1)          # change into the following year
    x = d["recession"]
    data = pd.concat([y.rename("dy"), x], axis=1).dropna()
    m = sm.OLS(data["dy"], sm.add_constant(data["recession"])).fit(
        cov_type="HAC", cov_kwds={"maxlags": 2})
    return m, len(data)


def recession_events(df: pd.DataFrame, col: str):
    """For each recession start, ln change over the next 1 and 2 years."""
    rec = df["recession"].fillna(0)
    starts = [y for y in rec.index[1:] if rec[y] > 0 and rec[y - 1] == 0]
    rows = []
    lc = np.log(df[col])
    for s in starts:
        if s + 2 in lc.index and not pd.isna(lc.get(s - 1)) and not pd.isna(lc.get(s + 2)):
            rows.append({"start": s, "1y after": lc[s + 1] - lc[s],
                         "2y after": lc[s + 2] - lc[s],
                         "year before": lc[s] - lc[s - 1]})
    return pd.DataFrame(rows).set_index("start")


def housing_link(df: pd.DataFrame) -> pd.DataFrame:
    pp = pd.read_csv(OUT / "per_person.csv", header=[0, 1], index_col=0)
    own = pp[("25 to 34", "per person")].rename("own_pp_25_34")
    from housing import assemble
    h = assemble()
    burden = h["burden"].groupby(h.index.year).mean().rename("burden")
    j = pd.concat([df["tfr"], df["gfr"], own, burden], axis=1).loc[1982:2024]
    return j


def main():
    pd.set_option("display.width", 160)
    pd.set_option("display.float_format", lambda v: f"{v:7.3f}")
    OUT.mkdir(exist_ok=True)
    df = load()
    n, ratio, mx = df.attrs["cbr_overlap"]
    print(f"CBR splice: {n} overlapping years, CDC/WB ratio {ratio:.4f}, max |diff| {mx:.2f}\n")

    print("1. Do births fall after recessions?  dln(rate) t->t+1 on share of year t in recession")
    for col, a, b in (("cbr", 1909, 2023), ("gfr", 1909, 2017), ("tfr", 1960, 2023),
                      ("cbr", 1909, 1945), ("cbr", 1946, 2023)):
        m, n = recession_test(df, col, a, b)
        print(f"   {col.upper():4} {a}-{b}: recession effect {m.params['recession']*100:+.2f}% "
              f"(t={m.tvalues['recession']:+.1f}), normal year {m.params['const']*100:+.2f}%, n={n}")

    ev = recession_events(df, "cbr")
    print("\n   Each recession: ln change in crude birth rate (x100)")
    print((ev * 100).round(1).to_string())
    print(f"   mean: year before {ev['year before'].mean()*100:+.1f}, 1y after "
          f"{ev['1y after'].mean()*100:+.1f}, 2y after {ev['2y after'].mean()*100:+.1f}")

    j = housing_link(df)
    print("\n2. Fertility, the housing canary and burden, 1982-2024")
    print("   levels:")
    print(j.corr().round(2).to_string())
    d = np.log(j).diff()
    print("   year-to-year changes (ln):")
    print(d.corr().round(2).to_string())
    print("   TFR change vs the PREVIOUS year's change in ownership and burden:")
    for c in ("own_pp_25_34", "burden"):
        r = d["tfr"].corr(d[c].shift(1))
        print(f"     {c:14} r = {r:+.2f}")

    df.to_csv(OUT / "fertility_annual.csv")
    chart(df, j)


def chart(df: pd.DataFrame, j: pd.DataFrame):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(1, 2, figsize=(16, 5.2))
    a = ax[0]
    a.plot(df.index, df["cbr"], label="crude birth rate (per 1,000)")
    a.plot(df.index, df["gfr"] / 4, label="general fertility rate / 4")
    rec = df["recession"].fillna(0)
    for y, v in rec.items():
        if v > 0:
            a.axvspan(y - 0.5, y + 0.5, color="grey", alpha=0.15 + 0.35 * v, lw=0)
    a.set_title("US births, 1909-2024 (grey: share of year in NBER recession)")
    a.legend(fontsize=8)

    a = ax[1]
    a.plot(j.index, j["tfr"], color="tab:blue", label="total fertility rate")
    a.set_ylabel("children per woman")
    a2 = a.twinx()
    a2.plot(j.index, j["own_pp_25_34"], color="tab:red", label="owning per person, age 25-34 (%)")
    a.set_title("Fertility and the housing canary")
    h1, l1 = a.get_legend_handles_labels()
    h2, l2 = a2.get_legend_handles_labels()
    a.legend(h1 + h2, l1 + l2, fontsize=8, loc="upper right")
    fig.tight_layout()
    path = OUT / "fertility.png"
    fig.savefig(path, dpi=110)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
