"""
california.py: California taxable sales (CDTFA open data portal), as
absolute real measures of contraction and pauperization.

Taxable sales are the sales-tax BASE (what was sold), so tax-rate changes
don't move them. Not taxable: groceries (food for home), most services,
utilities, so this is goods and restaurants, not all spending.

1. Statewide, quarterly 2009-, 65 business types; real 2024 $ per resident,
   each group deflated by its own price index:
     discretionary   restaurants and bars, clothing, furniture, electronics,
                     sporting goods/hobby/books
     necessities     taxable items at food stores, gasoline, health and personal care
     vehicles        motor vehicle and parts dealers
     business        "all other outlets": manufacturers, wholesalers,
                     contractors, information, professional services, rental
                     and leasing selling taxable goods, mostly to businesses: a
                     proxy for business buying of equipment and supplies
                     (deflated by the BEA equipment price index)
     leisure         accommodation, arts/entertainment/recreation
   Quarters are not seasonally adjusted: compare with the same quarter a year
   earlier.
2. Breadth: the share of counties (1997-, real totals) and of
   cities (2015-, ~480) whose real taxable sales are below the same quarter a
   year earlier. A contraction count, like the one in contraction.py.
3. Rich and poor cities (2015-): cities ranked by 2019 median household
   income (ACS 5-year), real retail taxable sales PER RESIDENT (ACS 5-year
   population by year) by income quintile, indexed to 2015-2019. If the
   poor quintile falls behind, the means to buy are concentrating.

Sources: cdtfa.ca.gov/dataportal/api/odata (no login): Taxable_Sales_by_Type_of_Business,
Taxable_Sales_Percent_Change_County, Taxable_Sales_Cities. Census ACS 5-year
API (key in ~/.config/census_api_key, never printed). FRED for CPIs, the
equipment deflator and California population.

Run from this directory:  python california.py
"""
import json
import re
import time
from pathlib import Path

import numpy as np
import pandas as pd
import requests

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
DATA = HERE / "data" / "cdtfa"
ODATA = "https://cdtfa.ca.gov/dataportal/api/odata/"
SETS = {"statewide": "Taxable_Sales_by_Type_of_Business", "county_totals": "Taxable_Sales_Percent_Change_County",
        "cities_type": "Taxable_Sales_Cities"}
KEY = Path.home() / ".config" / "census_api_key"
H = {"User-Agent": "Mozilla/5.0 (research script)"}

# Statewide business group code -> (group, deflator)
GROUPS = {
    "G15": ("discretionary", "CUSR0000SEFV"), "G08": ("discretionary", "CPIAPPSL"),
    "G02": ("discretionary", "CUSR0000SAH3"), "G03": ("discretionary", "CUSR0000SAD"),
    "G09": ("discretionary", "CPIRECSL"),
    "G05": ("necessities", "CPIAUCSL"), "G07": ("necessities", "CUSR0000SETB01"),
    "G06": ("necessities", "CUSR0000SAM1"),
    "G01": ("vehicles", "CUSR0000SETA01"),
    "OTH31": ("business", "EQUIP"), "OTH42": ("business", "EQUIP"), "OTH23": ("business", "EQUIP"),
    "OTH51": ("business", "EQUIP"), "OTH54": ("business", "EQUIP"), "OTH53": ("business", "EQUIP"),
    "OTH72": ("leisure", "CPIAUCSL"), "OTH71": ("leisure", "CPIAUCSL"),
    "TTL": ("total", "CPIAUCSL"), "CTR": ("retail_food", "CPIAUCSL"),
}


def download(refresh=False):
    DATA.mkdir(parents=True, exist_ok=True)
    for k, a in SETS.items():
        f = DATA / f"{k}.csv"
        if not refresh and f.exists() and time.time() - f.stat().st_mtime < 7 * 86400:
            continue
        rows, skip = [], 0
        while True:
            r = requests.get(ODATA + a, params={"$top": 50000, "$skip": skip}, headers=H, timeout=300)
            r.raise_for_status()
            v = r.json()["value"]
            rows += v
            if len(v) < 50000:
                break
            skip += 50000
        pd.DataFrame(rows).to_csv(f, index=False)


def qindex(y, q):
    return pd.PeriodIndex([f"{a}Q{str(b)[-1]}" for a, b in zip(y, q)], freq="Q")


def deflators() -> dict:
    out = {}
    for sid in {d for _, d in GROUPS.values()} | {"CPIAUCSL"}:
        s = fetch("Y033RD3Q086SBEA") if sid == "EQUIP" else fetch(sid)
        s = s.resample("QS").mean()
        s.index = s.index.to_period("Q")
        out[sid] = s.loc["2024"].mean() / s                   # multiply nominal -> 2024 $
    return out


def ca_pop() -> pd.Series:
    p = fetch("CAPOP") * 1000                                  # annual, July 1
    p.index = p.index.to_period("Q") + 2                      # -> Q3
    q = p.resample("Q").interpolate()
    last = q.index[-1]
    ext = pd.period_range(last + 1, pd.Period(pd.Timestamp.today(), "Q"), freq="Q")
    return pd.concat([q, pd.Series(q.iloc[-1], index=ext)])  # carry the last estimate forward


def statewide(defl) -> pd.DataFrame:
    s = pd.read_csv(DATA / "statewide.csv")
    s = s[s.BusinessGroupCode.isin(GROUPS)]
    s["q"] = qindex(s.CalendarYear, s.Quarter)
    pop = ca_pop()
    s["real"] = [v * defl[GROUPS[c][1]].get(q, np.nan) for v, c, q in zip(s.TaxableTransactionsAmount,
                                                                         s.BusinessGroupCode, s.q)]
    s["group"] = s.BusinessGroupCode.map(lambda c: GROUPS[c][0])
    g = s.pivot_table(index="q", columns="group", values="real", aggfunc="sum")
    g = g.div(pop.reindex(g.index), axis=0)                    # real $ per resident per quarter
    for c in list(g.columns):
        g[f"{c}_yoy"] = 100 * np.log(g[c] / g[c].shift(4))
    g["mix"] = g.discretionary_yoy - g.necessities_yoy
    return g


def breadth_counties(defl) -> pd.DataFrame:
    k = pd.read_csv(DATA / "county_totals.csv")
    code = pd.to_numeric(k.CountyCode, errors="coerce")
    k = k[code.between(1, 58)]
    k["q"] = qindex(k.CalendarYear, k.Quarter)
    # Per-capita figures start only in 2010; use real totals throughout so 2001 and 2008-09 count.
    # (County population growth, <1%/yr, makes this slightly lenient.)
    k["real"] = k.TotalTaxableTransactions * k.q.map(defl["CPIAUCSL"])
    p = k.pivot_table(index="q", columns="County", values="real")
    yoy = np.log(p / p.shift(4))
    share = 100 * (yoy < 0).sum(axis=1) / yoy.notna().sum(axis=1)
    return pd.DataFrame({"counties_contracting_pct": share.where(yoy.notna().sum(axis=1) > 40),
                         "counties": yoy.notna().sum(axis=1)})


def _norm(name: str) -> str:
    n = name.lower().split(",")[0]
    n = re.sub(r"\b(city|town|cdp)\b", "", n)
    n = re.sub(r"\(.*?\)", "", n)
    return re.sub(r"[^a-z]", "", n)


def acs_places() -> pd.DataFrame:
    f = DATA / "acs_places.json"
    if not f.exists():
        key = KEY.read_text().strip()
        out = {}
        for y in range(2015, 2025):
            v = "NAME,B01003_001E" + (",B19013_001E" if y == 2019 else "")
            r = requests.get(f"https://api.census.gov/data/{y}/acs/acs5",
                             params={"get": v, "for": "place:*", "in": "state:06", "key": key}, timeout=120)
            if r.status_code != 200:
                raise RuntimeError(f"ACS {y}: HTTP {r.status_code}")
            out[y] = r.json()
        f.write_text(json.dumps(out))
    d = json.loads(f.read_text())
    rows = []
    for y, tab in d.items():
        h = tab[0]
        for r in tab[1:]:
            rec = dict(zip(h, r))
            rows.append({"year": int(y), "key": _norm(rec["NAME"]), "pop": float(rec["B01003_001E"]),
                         "income": float(rec["B19013_001E"]) if "B19013_001E" in rec and rec["B19013_001E"] else np.nan})
    return pd.DataFrame(rows)


def cities(defl):
    c = pd.read_csv(DATA / "cities_type.csv", usecols=["CalendarYear", "Quarter", "City", "BusinessGroupCode",
                                                       "TaxableTransactionsAmount"])
    c = c[c.BusinessGroupCode.isin(["TTL", "CTR"])]
    c["q"] = qindex(c.CalendarYear, c.Quarter)
    c["real"] = c.TaxableTransactionsAmount * c.q.map(defl["CPIAUCSL"])
    tot = c[c.BusinessGroupCode == "TTL"].pivot_table(index="q", columns="City", values="real")
    ret = c[c.BusinessGroupCode == "CTR"].pivot_table(index="q", columns="City", values="real")
    yoy = np.log(tot / tot.shift(4)).replace([np.inf, -np.inf], np.nan)
    share = 100 * (yoy < 0).sum(axis=1) / yoy.notna().sum(axis=1)
    breadth = pd.DataFrame({"cities_contracting_pct": share.where(yoy.notna().sum(axis=1) > 300),
                            "cities": yoy.notna().sum(axis=1)})

    acs = acs_places()
    inc = acs[acs.year == 2019].drop_duplicates("key").set_index("key").income
    popy = acs.pivot_table(index="year", columns="key", values="pop", aggfunc="first")
    keymap = {city: _norm(city) for city in ret.columns}
    matched = [cty for cty, k in keymap.items() if k in inc.index and k in popy.columns and inc[k] > 0]
    print(f"\nCities matched to ACS: {len(matched)} of {len(ret.columns)}")
    r = ret[matched].copy()
    r.columns = [keymap[x] for x in matched]
    years = r.index.year
    pop = pd.DataFrame({k: popy[k].reindex(np.clip(years, popy.index.min(), popy.index.max())).values
                        for k in r.columns}, index=r.index)
    rpc = (r / pop).replace([np.inf, -np.inf], np.nan)
    q5 = pd.qcut(inc[r.columns], 5, labels=["poorest 20%", "2nd", "middle", "4th", "richest 20%"])
    # Quintile aggregate: total real retail sales / total population (not a mean of city ratios).
    agg = {}
    for lab in q5.cat.categories:
        cols = q5[q5 == lab].index
        agg[lab] = r[cols].sum(axis=1) / pop[cols].sum(axis=1)
    agg = pd.DataFrame(agg)
    a4 = agg.rolling(4).sum()
    base = a4.loc["2019Q4"]
    idx = 100 * a4 / base
    medinc = {lab: inc[q5[q5 == lab].index].median() for lab in q5.cat.categories}
    return breadth, agg, idx, medinc


def main():
    pd.set_option("display.width", 220)
    pd.set_option("display.float_format", lambda v: f"{v:9.1f}")
    download()
    OUT.mkdir(exist_ok=True)
    defl = deflators()
    g = statewide(defl)
    g4 = g[["discretionary", "necessities", "vehicles", "business", "leisure", "retail_food", "total"]].rolling(4).sum()
    print("California taxable sales, real 2024 $ per resident per year (4-quarter sums, Q4):")
    print(g4[g4.index.quarter == 4].to_string())
    last = g.index[-1]
    print(f"\nLatest {last} vs {last - 4}:", "  ".join(
        f"{c} {g.loc[last, c + '_yoy']:+.1f}%" for c in ("discretionary", "necessities", "vehicles", "business",
                                                        "leisure", "total")), f"  mix {g.loc[last, 'mix']:+.1f}")
    print("Worst same-quarter change in 2009 and 2020 (%):")
    for lab, a, b in (("2009", "2009Q1", "2010Q2"), ("2020", "2020Q1", "2021Q1")):
        x = g.loc[a:b]
        print(f"  {lab}: " + "  ".join(f"{c} {x[c + '_yoy'].min():+.1f}" for c in
                                      ("discretionary", "necessities", "vehicles", "business", "leisure")))
    g.index = g.index.astype(str)
    g.to_csv(OUT / "california_statewide.csv")

    bc = breadth_counties(defl)
    bcity, agg, idx, medinc = cities(defl)
    b = bc.join(bcity, how="outer")
    print("\nBreadth: % of counties / cities with real taxable sales below a year earlier:")
    show = b[(b.index.quarter == 2) | (b.index >= b.index[-6])].loc["2001":]
    print(show[["counties_contracting_pct", "cities_contracting_pct"]].to_string())
    b.index = b.index.astype(str)
    b.to_csv(OUT / "california_breadth.csv")

    print("\nRetail taxable sales per resident by city income quintile (2019 median household income), "
          "4-quarter sums, index 2019Q4 = 100:")
    print("  median incomes: " + ", ".join(f"{k} ${v:,.0f}" for k, v in medinc.items()))
    print(idx[idx.index.quarter == 4].dropna().to_string())
    print(f"  latest {idx.index[-1]}: " + "  ".join(f"{k} {v:.1f}" for k, v in idx.iloc[-1].items()))
    lvl = agg.rolling(4).sum()
    print("  real $ per resident per year, latest: " + "  ".join(f"{k} ${v:,.0f}" for k, v in lvl.iloc[-1].items()))
    idx.index = idx.index.astype(str)
    idx.to_csv(OUT / "california_city_quintiles.csv")
    chart(g, b, idx)


def chart(g, b, idx):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(1, 3, figsize=(20, 5.5))
    t = pd.PeriodIndex(g.index, freq="Q").to_timestamp(how="end")
    a = ax[0]
    for c in ("discretionary", "necessities", "vehicles", "business", "leisure"):
        a.plot(t, g[f"{c}_yoy"], label=c)
    a.axhline(0, color="grey", lw=0.6)
    a.set_ylim(-60, 60)
    a.set_title("California taxable sales per resident, real, % vs same quarter a year earlier")
    a.legend(fontsize=8)
    a = ax[1]
    tb = pd.PeriodIndex(b.index, freq="Q").to_timestamp(how="end")
    a.plot(tb, b.counties_contracting_pct, label="counties (58)")
    a.plot(tb, b.cities_contracting_pct, label="cities (~480)")
    a.axhline(50, color="grey", lw=0.6)
    a.set_title("Breadth: % of places with real taxable sales below a year earlier")
    a.legend(fontsize=8)
    a = ax[2]
    ti = pd.PeriodIndex(idx.index, freq="Q").to_timestamp(how="end")
    for c in idx.columns:
        a.plot(ti, idx[c], label=c)
    a.axhline(100, color="grey", lw=0.6)
    a.set_title("Retail taxable sales per resident by city income quintile, 2019Q4 = 100")
    a.legend(fontsize=8)
    fig.tight_layout()
    path = OUT / "california.png"
    fig.savefig(path, dpi=100)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
