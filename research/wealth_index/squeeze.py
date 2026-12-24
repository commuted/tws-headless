"""
squeeze.py: a yearly middle-squeeze indicator from children by income.

The raw pattern (children per household against household income) is
U-shaped, but three things distort it:
  1. Children change income: mothers cut hours, so families with children
     slide down the income scale.            FIX: income EXCLUDING the
                                              mother's own earnings.
  2. Family type travels with income: single parents cluster low, two-earner
     couples high.                           FIX: opposite-sex married
                                              couples only, mother 30-44.
  3. Household size: the same income goes less far in a bigger household.
                                              FIX: divide by sqrt(ADULTS).
     Adults, not all members: counting the children would let more children
     mechanically lower the income they are being compared against, which
     is the reverse cause of fix 1 coming back in.

Sample per year: ACS PUMS persons who are the householder or spouse
(REL 2006-09, RELP 2010-18, RELSHIPP 2019-; codes 0/1 and 20/21) in
married-couple households (HHT=1), paired by SERIALNO, opposite-sex, the
woman aged 30-44. Weighted by the household weight WGTP.

Outcomes: NOC, own children under 18 in the household (stock), and FER,
whether the mother gave birth in the past 12 months (flow).

Income is ranked into deciles WITHIN each year, so inflation and real
growth do not move the brackets. Outcomes are age-standardized over the
mother's 5-year age band (30-34, 35-39, 40-44), fixed pooled weights.

Indicators per year:
  middle / top     mean of deciles 3-6 over mean of deciles 9-10
  middle / bottom  mean of deciles 3-6 over mean of deciles 1-2
Falling middle/top = the middle losing ground to the top.

2020 has no 1-year file. Key: ~/.config/census_api_key, never printed.
Run from this directory:  python squeeze.py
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
YEARS = list(range(2006, 2020)) + [2021, 2022, 2023, 2024]
BANDS = [(30, 34), (35, 39), (40, 44)]
MID, TOP, BOT = [3, 4, 5, 6], [9, 10], [1, 2]


def key() -> str:
    return (Path.home() / ".config" / "census_api_key").read_text().strip()


def rel_spec(year: int):
    if year >= 2019:
        return "RELSHIPP", "20:21"
    if year >= 2010:                      # checked per year: 2008-09 still use REL
        return "RELP", "0:1"
    return "REL", "0:1"


def download(year: int) -> pd.DataFrame:
    adj = "ADJINC" if year >= 2008 else "ADJUST"
    rel, codes = rel_spec(year)
    url = (f"https://api.census.gov/data/{year}/acs/acs1/pums?"
           f"get=SERIALNO,SEX,AGEP,PERNP,HINCP,NOC,NRC,NP,FER,WGTP,{adj}"
           f"&{rel}={codes}&HHT=1&key={key()}")
    for attempt in range(4):
        try:
            with urllib.request.urlopen(url, timeout=900) as r:
                rows = json.load(r)
            break
        except Exception as e:                    # never echo the URL (it holds the key)
            if attempt == 3:
                raise RuntimeError(f"{year}: download failed: {type(e).__name__}") from None
            time.sleep(15 * (attempt + 1))
    df = pd.DataFrame(rows[1:], columns=rows[0]).iloc[:, :11]
    df.columns = ["SERIALNO", "SEX", "AGEP", "PERNP", "HINCP", "NOC", "NRC", "NP", "FER", "WGTP", "ADJ"]
    num = df.columns.drop("SERIALNO")
    df[num] = df[num].apply(pd.to_numeric, errors="coerce")
    return df


def wquantile_rank(x: np.ndarray, w: np.ndarray, n: int = 10) -> np.ndarray:
    """Weighted n-tile (1..n) of each x."""
    order = np.argsort(x, kind="mergesort")
    cw = np.cumsum(w[order]) / w.sum()
    ranks = np.empty(len(x), dtype=int)
    ranks[order] = np.minimum((cw * n).astype(int) + 1, n)
    # Upper edge: a value sitting exactly on a boundary stays in the lower tile.
    return ranks


def reduce(year: int, raw: pd.DataFrame, cpi: pd.Series) -> pd.DataFrame:
    raw = raw.dropna(subset=["SEX", "AGEP", "HINCP", "WGTP"])
    g = raw.groupby("SERIALNO")
    pairs = raw[g["SEX"].transform("count") == 2]
    sexes = pairs.groupby("SERIALNO")["SEX"].transform("sum")
    pairs = pairs[sexes == 3]                              # one man (1) + one woman (2)
    mom = pairs[pairs["SEX"] == 2].set_index("SERIALNO")
    mom = mom[(mom["AGEP"] >= 30) & (mom["AGEP"] <= 44) & (mom["HINCP"] > -60000)]
    adj = mom["ADJ"] / 1e6 if mom["ADJ"].max() > 100 else mom["ADJ"]
    inc_ex = (mom["HINCP"] - mom["PERNP"].fillna(0)) * adj
    adults = np.maximum(2, mom["NP"] - mom["NRC"].fillna(0))
    eq = inc_ex / np.sqrt(adults)
    d = pd.DataFrame({
        "w": mom["WGTP"], "noc": mom["NOC"].clip(lower=0), "birth": (mom["FER"] == 1).astype(float),
        "eq24": eq * cpi[2024] / cpi[year], "age": mom["AGEP"],
    })
    d["decile"] = wquantile_rank(d["eq24"].values, d["w"].values)
    d["band"] = pd.cut(d["age"], [29, 34, 39, 44], labels=["30-34", "35-39", "40-44"])
    out = d.groupby(["decile", "band"], observed=True).apply(lambda x: pd.Series({
        "w": x.w.sum(), "noc_w": (x.w * x.noc).sum(), "birth_w": (x.w * x.birth).sum(),
        "n": len(x)}), include_groups=False).reset_index()
    med = d.groupby("decile").apply(
        lambda x: np.interp(0.5, np.cumsum(x.sort_values("eq24").w) / x.w.sum(),
                            x.sort_values("eq24").eq24), include_groups=False)
    out["median_eq24"] = out["decile"].map(med)
    out.insert(0, "year", year)
    out.attrs["n_couples"] = len(d)
    return out


def collect() -> pd.DataFrame:
    ACS.mkdir(parents=True, exist_ok=True)
    cpi = fetch("CPIAUCSL")
    cpi = cpi.groupby(cpi.index.year).mean()
    parts = []
    for y in YEARS:
        path = ACS / f"squeeze_{y}.csv"
        if not path.exists():
            t0 = time.time()
            red = reduce(y, download(y), cpi)
            red.to_csv(path, index=False)
            print(f"  {y}: {red.attrs['n_couples']:,} couples with the woman 30-44, "
                  f"{time.time()-t0:.0f}s", flush=True)
        parts.append(pd.read_csv(path))
    return pd.concat(parts, ignore_index=True)


def standardized(agg: pd.DataFrame) -> pd.DataFrame:
    weights = agg.groupby("band").w.sum()
    weights = weights / weights.sum()
    rows = []
    for (y, dec), g in agg.groupby(["year", "decile"]):
        g = g.set_index("band")
        noc = (g.noc_w / g.w).reindex(weights.index)
        bir = (g.birth_w / g.w).reindex(weights.index)
        rows.append({"year": y, "decile": dec,
                     "children": (noc * weights).sum(),
                     "births_per_1000": 1000 * (bir * weights).sum(),
                     "median_eq24": g.median_eq24.iloc[0], "n": g.n.sum()})
    return pd.DataFrame(rows)


def indicators(s: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for y, g in s.groupby("year"):
        g = g.set_index("decile")
        r = {"year": y}
        for col, tag in (("children", "kids"), ("births_per_1000", "births")):
            mid, top, bot = g.loc[MID, col].mean(), g.loc[TOP, col].mean(), g.loc[BOT, col].mean()
            r[f"{tag}_mid/top"] = mid / top
            r[f"{tag}_mid/bottom"] = mid / bot
            r[f"{tag}_all"] = g[col].mean()
        rows.append(r)
    return pd.DataFrame(rows).set_index("year")


def context() -> pd.DataFrame:
    from housing import assemble
    h = assemble()
    burden = h["burden"].groupby(h.index.year).mean().rename("burden")
    pti = h["pti"].groupby(h.index.year).mean().rename("payment/earnings")
    pp = pd.read_csv(OUT / "per_person.csv", header=[0, 1], index_col=0)
    own = pp[("25 to 34", "per person")].rename("own_pp_25_34")
    own.index = own.index.astype(int)
    return pd.concat([burden, pti, own], axis=1)


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:7.3f}")
    agg = collect()
    s = standardized(agg)
    ind = indicators(s)
    s.to_csv(OUT / "squeeze_deciles.csv", index=False)
    ind.to_csv(OUT / "squeeze_indicators.csv")

    pooled = s.groupby("decile")[["children", "births_per_1000", "median_eq24"]].mean()
    print("\nPooled 2006-2024, married couples, mother 30-44, age-standardized:")
    print("(income = household income minus mother's earnings, / sqrt(adults), 2024 $)")
    print(pooled.to_string())

    print("\nYearly indicators (mid = deciles 3-6, top = 9-10, bottom = 1-2):")
    print(ind.to_string())

    ctx = context()
    j = ind.join(ctx, how="inner")
    print("\nCorrelation with housing, levels (n=%d):" % len(j))
    print(j.corr().loc[ind.columns, ctx.columns].to_string())
    print("\nCorrelation with housing, year-to-year changes:")
    dj = j.diff()
    print(dj.corr().loc[ind.columns, ctx.columns].to_string())
    chart(s, ind, ctx)


def chart(s, ind, ctx):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(1, 3, figsize=(18, 5))
    a = ax[0]
    for y in (2006, 2010, 2015, 2019, 2024):
        g = s[s.year == y]
        a.plot(g.decile, g.children, marker="o", label=str(y))
    a.set_xlabel("income decile (excl. mother's earnings, per adult)")
    a.set_title("Children under 18 at home, married mothers 30-44")
    a.legend(fontsize=8)
    a = ax[1]
    for y in (2006, 2010, 2015, 2019, 2024):
        g = s[s.year == y]
        a.plot(g.decile, g.births_per_1000, marker="o", label=str(y))
    a.set_xlabel("income decile")
    a.set_title("Births per 1,000 in past 12 months, same women")
    a.legend(fontsize=8)
    a = ax[2]
    a.plot(ind.index, ind["kids_mid/top"], "o-", label="children: middle / top")
    a.plot(ind.index, ind["births_mid/top"], "o-", label="births: middle / top")
    a.axvspan(2007.9, 2009.5, color="grey", alpha=0.2)
    a.set_ylabel("ratio")
    a2 = a.twinx()
    c = ctx.loc[2006:2024]
    a2.plot(c.index, c["payment/earnings"] * 100, "k--", alpha=0.6, label="house payment / median earnings, %")
    h1, l1 = a.get_legend_handles_labels()
    h2, l2 = a2.get_legend_handles_labels()
    a.legend(h1 + h2, l1 + l2, fontsize=8, loc="lower left")
    a.set_title("Middle squeeze indicator vs housing burden")
    fig.tight_layout()
    path = OUT / "squeeze.png"
    fig.savefig(path, dpi=110)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
