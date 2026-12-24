"""
lottery.py: is lottery spending DESPERATION or DISCRETIONARY? And how large
is the "hope tax"?

The test. Discretionary spending (a night out, a vacation) falls when times
get hard. Spending driven by desperation (buying a way out when there is no
other) should hold up or rise. So within each state, compare how real lottery
ticket sales per person move with that state's unemployment and real income:

  ln(real sales per person)[s,y] = state effect + year effect
                                   + b * unemployment rate[s,y]
                                   + g * ln(real income per person)[s,y]

Year effects absorb everything national: multistate jackpot runs (Powerball,
Mega Millions), national trends, inflation. State effects absorb each state's
games and prize rules. What's left is: when THIS state's economy worsens
relative to the others, do its residents buy more or fewer tickets?
  desperation      b > 0  and/or  g < 0
  discretionary    b < 0  and/or  g > 0
The same regression on the general sales tax (taxable consumption: largely
discretionary) is the benchmark for how ordinary spending behaves.

Plus first differences (year-to-year changes), a version that drops game
launches and big structural jumps, and the national series through 2001,
2008-09 and 2020.

Hope tax: the state's take ("proceeds available" after prizes and
administration) as a share of ticket sales, and per person.

Sources: Census Annual Survey of State Government Finances. Lottery total
ticket sales (item Z51), proceeds available (Z54), general sales tax (T09).
2012-2024 from the Census API (key in ~/.config/census_api_key, never
printed); 1996-2011 from the yearly flat files at www2.census.gov. Fiscal
years (mostly July-June). Unemployment ({ST}UR), per-capita personal income
({ST}PCPI) and population ({ST}POP) from FRED; poverty rate from Census SAIPE.

Run from this directory:  python lottery.py
"""
import json
import re
from pathlib import Path

import numpy as np
import pandas as pd
import requests

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
DATA = HERE / "data" / "lottery"
KEY = Path.home() / ".config" / "census_api_key"
API = "https://api.census.gov/data/timeseries/govsstatefin"
HIST = "https://www2.census.gov/programs-surveys/state/datasets/{y}/historical-datasets/"
ITEMS = {"Z51": "sales", "Z54": "proceeds", "T09": "gen_sales_tax"}

# Census government state codes (alphabetical, DC = 09) in the flat files.
CENSUS_CODES = ["AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL", "GA", "HI", "ID", "IL", "IN",
                "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH",
                "NJ", "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT",
                "VT", "VA", "WA", "WV", "WI", "WY"]
FIPS = {"01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA", "08": "CO", "09": "CT", "10": "DE",
        "11": "DC", "12": "FL", "13": "GA", "15": "HI", "16": "ID", "17": "IL", "18": "IN", "19": "IA",
        "20": "KS", "21": "KY", "22": "LA", "23": "ME", "24": "MD", "25": "MA", "26": "MI", "27": "MN",
        "28": "MS", "29": "MO", "30": "MT", "31": "NE", "32": "NV", "33": "NH", "34": "NJ", "35": "NM",
        "36": "NY", "37": "NC", "38": "ND", "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI",
        "45": "SC", "46": "SD", "47": "TN", "48": "TX", "49": "UT", "50": "VT", "51": "VA", "53": "WA",
        "54": "WV", "55": "WI", "56": "WY"}


def _get(url, params=None):
    """GET without ever echoing the URL (it can carry the API key)."""
    try:
        r = requests.get(url, params=params, headers={"User-Agent": "Mozilla/5.0 (research script)"}, timeout=60)
    except requests.RequestException as e:
        raise RuntimeError(f"download failed ({type(e).__name__})") from None
    if r.status_code != 200:
        raise RuntimeError(f"download failed (HTTP {r.status_code})")
    return r


def api_items() -> pd.DataFrame:
    rows = []
    for code, name in ITEMS.items():
        f = DATA / f"api_{code}.json"
        if not f.exists():
            r = _get(API, {"get": "AGG_DESC,AMOUNT,ITEM_CODE", "for": "state:*", "time": f"from 2012 to {pd.Timestamp.today().year - 1}",
                           "ITEM_CODE": code, "key": KEY.read_text().strip()})
            f.write_text(r.text)
        d = json.loads(f.read_text())
        h = d[0]
        for r in d[1:]:
            rec = dict(zip(h, r))
            rows.append({"st": FIPS.get(rec["state"]), "year": int(rec["time"]), "item": name,
                         "amount": float(rec["AMOUNT"])})
    return pd.DataFrame(rows)


def hist_items() -> pd.DataFrame:
    rows = []
    for y in range(1992, 2012):
        cached = sorted(DATA.glob(f"y{y}_*"))
        if not cached:
            try:
                idx = _get(HIST.format(y=y)).text
            except RuntimeError:
                continue
            m = re.search(r'href="([^"?/]+\.txt)"', idx)
            if not m:
                continue
            (DATA / f"y{y}_{m.group(1)}").write_bytes(_get(HIST.format(y=y) + m.group(1)).content)
            cached = sorted(DATA.glob(f"y{y}_*"))
        for line in cached[0].read_text(errors="ignore").splitlines():
            code = line[0:2]
            if code == "00" or not code.isdigit():
                continue
            item, amt = line[14:17], line[17:29]
            if item not in ITEMS:                       # 1999 layout: whitespace separated
                parts = line.split()
                if len(parts) >= 3 and parts[-2] in ITEMS:
                    item, amt = parts[-2], parts[-1]
                else:
                    continue
            i = int(code) - 1
            if 0 <= i < len(CENSUS_CODES) and amt.strip().isdigit():
                rows.append({"st": CENSUS_CODES[i], "year": y, "item": ITEMS[item], "amount": float(amt)})
    return pd.DataFrame(rows)


def finance() -> pd.DataFrame:
    DATA.mkdir(parents=True, exist_ok=True)
    d = pd.concat([hist_items(), api_items()])
    p = d.pivot_table(index=["st", "year"], columns="item", values="amount", aggfunc="sum")
    return p * 1000                                     # $ thousands -> $


def fiscal_year_mean(s: pd.Series) -> pd.Series:
    """Monthly series -> mean over July(y-1)..June(y), labelled y."""
    s = s.copy()
    s.index = s.index + pd.DateOffset(months=6)
    return s.groupby(s.index.year).mean()


def saipe() -> pd.DataFrame:
    f = DATA / "saipe_state.json"
    if not f.exists():
        r = _get("https://api.census.gov/data/timeseries/poverty/saipe",
                 {"get": "SAEPOVRTALL_PT", "for": "state:*", "time": f"from 1995 to {pd.Timestamp.today().year - 1}",
                  "key": KEY.read_text().strip()})
        f.write_text(r.text)
    d = json.loads(f.read_text())
    t = pd.DataFrame(d[1:], columns=d[0])
    t["st"] = t["state"].map(FIPS)
    t["year"] = t["time"].astype(int)
    t["poverty"] = pd.to_numeric(t["SAEPOVRTALL_PT"], errors="coerce")
    return t.set_index(["st", "year"])[["poverty"]]


def panel() -> pd.DataFrame:
    fin = finance()
    cpi = fetch("CPIAUCSL")
    defl = fiscal_year_mean(cpi)
    defl = defl.loc[2024] / defl                         # nominal -> 2024 $
    cpi_cy = cpi.groupby(cpi.index.year).mean()
    cpi_cy = cpi_cy.loc[2024] / cpi_cy
    recs = []
    for st in sorted(set(fin.index.get_level_values(0))):
        if st == "DC":
            continue
        ur = fiscal_year_mean(fetch(f"{st}UR"))
        inc = fetch(f"{st}PCPI")
        inc = pd.Series(inc.values, index=inc.index.year) * cpi_cy.reindex(inc.index.year).values
        pop = fetch(f"{st}POP")
        pop = pd.Series(pop.values * 1000, index=pop.index.year)
        f = fin.loc[st]
        df = pd.DataFrame({"sales": f.get("sales"), "proceeds": f.get("proceeds"),
                           "gen_sales_tax": f.get("gen_sales_tax")})
        df["ur"] = ur.reindex(df.index)
        # Calendar-year income/pop, averaged over the two years a fiscal year spans.
        df["inc_real"] = ((inc + inc.shift(1)) / 2).reindex(df.index)
        df["pop"] = pop.reindex(df.index)
        df["defl"] = defl.reindex(df.index)
        df["st"] = st
        recs.append(df)
    p = pd.concat(recs).reset_index().rename(columns={"index": "year"})
    p = p.merge(saipe().reset_index(), on=["st", "year"], how="left")
    for c in ("sales", "proceeds", "gen_sales_tax"):
        p[f"{c}_pc"] = p[c] * p["defl"] / p["pop"]
    p["take"] = 100 * p["proceeds"] / p["sales"]
    # Lottery start-up years: drop the first 3 years with positive sales.
    p = p.sort_values(["st", "year"])
    p["yrs_running"] = p.groupby("st")["sales"].transform(lambda s: (s > 0).cumsum())
    first = p[p.sales > 0].groupby("st").year.min()
    p["new_lottery"] = p.st.map(first).gt(1996) & (p.yrs_running <= 3)
    return p


def fe_regress(p, ycol, label, drop_jumps=False):
    import statsmodels.formula.api as smf
    d = p[(p[ycol] > 0) & p.ur.notna() & p.inc_real.notna() & ~p.new_lottery].copy()
    d["y"] = np.log(d[ycol])
    d["lninc"] = np.log(d.inc_real)
    if drop_jumps:                                      # structural game changes (VLTs, Powerball entry...)
        d = d.sort_values(["st", "year"])
        jump = d.groupby("st")["y"].diff().abs() > 0.25
        d = d[~jump]
    out = {}
    m = smf.ols("y ~ ur + lninc + C(st) + C(year)", data=d).fit(
        cov_type="cluster", cov_kwds={"groups": pd.factorize(d.st)[0]})
    out["levels"] = m
    d = d.sort_values(["st", "year"])
    for c in ("y", "ur", "lninc"):
        d[f"d_{c}"] = d.groupby("st")[c].diff()
    dd = d.dropna(subset=["d_y", "d_ur", "d_lninc"])
    dd = dd[dd.groupby("st")["year"].diff() == 1]
    m2 = smf.ols("d_y ~ d_ur + d_lninc + C(year)", data=dd).fit(
        cov_type="cluster", cov_kwds={"groups": pd.factorize(dd.st)[0]})
    out["changes"] = m2
    print(f"\n{label}  (n={int(m.nobs)} state-years, {d.st.nunique()} states)")
    print(f"  levels, state+year effects:  unemployment {100 * m.params['ur']:+.1f}% per point "
          f"(t={m.tvalues['ur']:+.1f})   income elasticity {m.params['lninc']:+.2f} (t={m.tvalues['lninc']:+.1f})")
    print(f"  year-to-year changes:        unemployment {100 * m2.params['d_ur']:+.1f}% per point "
          f"(t={m2.tvalues['d_ur']:+.1f})   income elasticity {m2.params['d_lninc']:+.2f} (t={m2.tvalues['d_lninc']:+.1f})")
    return out


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:9.2f}")
    p = panel()
    OUT.mkdir(exist_ok=True)
    p.to_csv(OUT / "lottery_panel.csv", index=False)
    live = p[p.sales > 0]
    print(f"Lottery states by year: {live.groupby('year').st.nunique().iloc[0]} ({live.year.min()}) -> "
          f"{live.groupby('year').st.nunique().iloc[-1]} ({live.year.max()})")

    # National: real sales per person in lottery states.
    nat = live.groupby("year").apply(lambda g: pd.Series({
        "sales_pc": (g.sales * g.defl).sum() / g["pop"].sum(),
        "proceeds_pc": (g.proceeds * g.defl).sum() / g["pop"].sum(),
        "take": 100 * g.proceeds.sum() / g.sales.sum(),
        "ur": np.average(g.ur, weights=g["pop"]),
        "states": g.st.nunique()}), include_groups=False)
    nat["sales_yoy"] = 100 * np.log(nat.sales_pc / nat.sales_pc.shift(1))
    print("\nNational (lottery states), real 2024 $ per person, fiscal years:")
    print(nat.to_string())

    print("\n=== Does lottery spending rise or fall when a state's economy worsens? ===")
    lot = fe_regress(p, "sales_pc", "LOTTERY ticket sales per person (real)")
    fe_regress(p, "sales_pc", "LOTTERY, dropping |change| > 25% (game launches / structural jumps)", drop_jumps=True)
    fe_regress(p, "gen_sales_tax_pc", "BENCHMARK: general sales tax per person (taxable consumption)")

    # Poverty, within state (SAIPE from 1995; 1996-2024 overlap).
    import statsmodels.formula.api as smf
    d = p[(p.sales_pc > 0) & p.poverty.notna() & ~p.new_lottery].copy()
    d["y"] = np.log(d.sales_pc)
    m = smf.ols("y ~ poverty + np.log(inc_real) + C(st) + C(year)", data=d).fit(
        cov_type="cluster", cov_kwds={"groups": pd.factorize(d.st)[0]})
    print(f"\n  lottery vs poverty rate, state+year effects: {100 * m.params['poverty']:+.1f}% per point "
          f"(t={m.tvalues['poverty']:+.1f}), n={int(m.nobs)}")

    # Cross-section (between states): who plays more? Supply (game mix, prize payout) dominates here.
    last = p[(p.year >= p.year.max() - 2) & (p.sales_pc > 0)].groupby("st").mean(numeric_only=True)
    print(f"\nBetween states (avg of last 3 years, {len(last)} states): corr of sales per person with "
          f"income {last.sales_pc.corr(last.inc_real):+.2f}, poverty {last.sales_pc.corr(last.poverty):+.2f}, "
          f"unemployment {last.sales_pc.corr(last.ur):+.2f}")
    top = last.sort_values("sales_pc", ascending=False)
    print("  highest:", ", ".join(f"{s} ${v:,.0f}" for s, v in top.sales_pc.head(6).items()))
    print("  lowest: ", ", ".join(f"{s} ${v:,.0f}" for s, v in top.sales_pc.tail(6).items()))

    # Hope tax.
    y = p.year.max()
    cur = p[(p.year == y) & (p.sales > 0)]
    print(f"\nHope tax, FY{y}: tickets ${cur.sales.sum() / 1e9:,.1f}bn, state take ${cur.proceeds.sum() / 1e9:,.1f}bn "
          f"= {100 * cur.proceeds.sum() / cur.sales.sum():.0f}% of every dollar; "
          f"${(cur.sales * cur.defl).sum() / cur['pop'].sum():,.0f} tickets and "
          f"${(cur.proceeds * cur.defl).sum() / cur['pop'].sum():,.0f} take per resident")
    nat.to_csv(OUT / "lottery_national.csv")
    chart(nat, last)


def chart(nat, last):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(1, 2, figsize=(15, 5))
    a = ax[0]
    a.plot(nat.index, nat.sales_pc, "o-", label="ticket sales per person (real 2024 $)")
    a.plot(nat.index, nat.proceeds_pc, "s-", label="state take per person")
    for s, e in ((2001, 2002), (2008, 2010), (2020, 2021)):
        a.axvspan(s, e, color="grey", alpha=0.2, lw=0)
    a.set_title("Lottery states: real spending per resident (fiscal years)")
    a.legend(fontsize=8)
    b = a.twinx()
    b.plot(nat.index, nat.ur, color="tab:red", lw=1, alpha=0.6)
    b.set_ylabel("unemployment % (red)")
    a = ax[1]
    a.scatter(last.inc_real / 1000, last.sales_pc)
    for s, r in last.iterrows():
        a.annotate(s, (r.inc_real / 1000, r.sales_pc), fontsize=7)
    a.set_xlabel("real personal income per person ($k)")
    a.set_ylabel("lottery tickets per person ($)")
    a.set_title("Between states, last 3 years")
    fig.tight_layout()
    path = OUT / "lottery.png"
    fig.savefig(path, dpi=110)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
