"""
menagerie.py: every ABSOLUTE measure built so far, in one table.

Absolute = a real amount per person (or a count/age), not a ratio, so a
contraction in which everything moves back together still shows. Each row:
frequency, class, latest value and date, change over about a year, and
whether that change reads as better, worse, or neutral (no direction is
good in itself, e.g. bond issuance depends on what it funds).

Classes (from the index design):
  creation      output/investment/credit for growth (absolute wealth)
  maintenance   credit sustaining consumption
  extraction    money leaving productive use (buybacks, debt beyond need)
  delay         time lost before adult milestones (higher = worse)
  distribution  real wealth per household by group (pauperization)
  price         the price of growth credit (higher = worse)
  hoarding      gold withdrawn into hoards vs gold used in industry (fear;
                tonnes, so the gold price doesn't move it)
  consumption   real retail spending per person, necessities vs discretionary

Reads the CSVs that the other scripts write to out/; run those first
(contraction, corp, credit, delay, fertility, wealth, gold, retail, california,
california_fast, cdtfa_annual).

Run from this directory:  python menagerie.py
"""
from pathlib import Path

import numpy as np
import pandas as pd

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"


def rows():
    r = []

    def add(name, freq, cls, s, unit, good_up=True, yoy=None, note=""):
        s = s.dropna()
        if s.empty:
            return
        t = s.index[-1]
        if yoy is None:
            prev = s[s.index <= t - pd.Timedelta(days=330)]
            chg = (s.iloc[-1] - prev.iloc[-1]) if len(prev) else np.nan
            chg_txt = f"{chg:+,.2f} {unit}" if not np.isnan(chg) else "-"
        else:
            y = yoy.dropna()
            chg = y.iloc[-1] if len(y) else np.nan
            chg_txt = f"{chg:+.1f}%" if not np.isnan(chg) else "-"
        if np.isnan(chg) or good_up is None:
            sig = "neutral" if good_up is None else "-"
        else:
            sig = "better" if (chg > 0) == good_up else "worse"
        r.append({"measure": name, "freq": freq, "class": cls,
                  "latest": f"{s.iloc[-1]:,.2f} {unit}".strip(), "as of": str(pd.Timestamp(t).date()),
                  "vs ~1y ago": chg_txt, "signal": sig, "note": note})

    d = pd.read_csv(OUT / "contraction_daily.csv", index_col=0, parse_dates=True)
    add("Wage bill (withheld taxes, 20 bd)", "daily", "creation", d["wage_real_pc"] * 1000, "$/person",
        yoy=d["wage_yoy"], note="tax-law changes move it (2018, 2023)")
    w = pd.read_csv(OUT / "contraction_weekly.csv", index_col=0, parse_dates=True)
    add("Business loans (C&I)", "weekly", "creation", w["ci_real_pc"], "$/person", yoy=w["ci_yoy"],
        note="2020-21 drawdowns/PPP not growth")
    add("Growth credit incl. construction", "weekly", "creation", w["growth_real_pc"], "$/person",
        yoy=w["growth_yoy"], note="construction from 2015")
    add("Maintenance credit (cards + consumer)", "weekly", "maintenance", w["maint_real_pc"], "$/person",
        yoy=w["maint_yoy"], good_up=False, note="rising = borrowing to sustain")
    add("Credit mix (growth - maintenance)", "weekly", "creation", w["mix"], "pts")
    sp = fetch("BAA10Y")
    add("Baa corporate spread", "daily", "price", sp, "pts", good_up=False)

    c = pd.read_csv(OUT / "corp_quarterly.csv", index_col=0, parse_dates=True)
    add("Corporate capital spending", "quarterly", "creation", c["capex_real_pc"], "$/person/yr",
        yoy=c["capex_yoy"])
    add("Corporate internal funds", "quarterly", "creation", c["internal_real_pc"], "$/person/yr",
        yoy=c["internal_yoy"])
    add("Net corporate bonds issued", "quarterly", "extraction", c["net_bonds_real_pc"], "$/person/yr",
        good_up=None, note="good or bad depends on use: see next rows")
    add("Net buybacks", "quarterly", "extraction", c["buybacks_real_pc"], "$/person/yr", good_up=False)
    add("Financing gap (capex - internal)", "quarterly", "creation", c["gap"], "$bn/yr",
        good_up=None, note="<0: investment needs no outside money")
    add("Debt raised beyond investment need", "quarterly", "extraction", c["debt_beyond_growth"],
        "$bn/yr", good_up=False)

    cr = pd.read_csv(OUT / "credit_access.csv", index_col=0)
    cr.index = pd.to_datetime(cr.index.astype(str) + "-12-31")
    add("Young purchase loans per 1,000 aged 25-34", "annual", "creation", cr["young_loans_per_1k"], "")
    add("Buyers below 'good' credit", "annual", "creation", cr["pct_below_good"], "%",
        note="width of the credit box")

    dc = pd.read_csv(OUT / "delay_components.csv", index_col=0)
    dc.index = pd.to_datetime(dc.index.astype(str) + "-12-31")
    add("Owning per person, 25-34", "annual", "delay", -dc["own_pp_25_34"], "%")
    add("Heading a household, 25-34", "annual", "delay", -dc["headship_25_34"], "%")
    add("Age at first birth (ACS proxy)", "annual", "delay", dc["afb_all"], "yrs", good_up=False)
    add("Age at first birth, married <$50k", "annual", "delay", dc["afb_low"], "yrs", good_up=False)
    di = pd.read_csv(OUT / "delay_index.csv", index_col=0)
    di.index = pd.to_datetime(di.index.astype(str) + "-12-31")
    add("Delay composite", "annual", "delay", di["composite"], "sd", good_up=False,
        note="2025 = housing only (family data ends 2024)")

    fe = pd.read_csv(OUT / "fertility_annual.csv", index_col=0)
    fe.index = pd.to_datetime(fe.index.astype(str) + "-12-31")
    add("Total fertility rate", "annual", "delay", fe["tfr"], "children/woman")

    # Distribution: real net worth per household (DFA, quarterly), from wealth.py.
    wh = pd.read_csv(OUT / "wealth_per_household.csv", index_col=0)
    wh.index = pd.PeriodIndex(wh.index, freq="Q").to_timestamp(how="end")
    for grp, label in (("Bottom50", "bottom 50%"), ("Next40", "next 40%"), ("Next9", "next 9%"),
                       ("TopPt1", "top 0.1%")):
        s = wh[grp]
        prev = s.shift(4)
        add(f"Net worth per household, {label}", "quarterly", "distribution", s, "$ (2024)",
            yoy=100 * np.log(s / prev) if (s > 0).all() else None)
    wa = pd.read_csv(OUT / "wealth_per_household_by_age.csv", index_col=0)
    wa.index = pd.PeriodIndex(wa.index, freq="Q").to_timestamp(how="end")
    add("Net worth per household, under 40 (mean)", "quarterly", "distribution", wa["ageunder40"],
        "$ (2024)", yoy=100 * np.log(wa["ageunder40"] / wa["ageunder40"].shift(4)),
        note="mean: pulled up by rich young households")

    # Hoarding: gold (gold.py). WGC quarterly from 2022; GLD daily.
    gd = pd.read_csv(OUT / "gold_daily.csv", index_col=0, parse_dates=True)
    add("Gold held by GLD", "daily", "hoarding", gd["gld_tonnes"], "t", good_up=False,
        note="largest gold ETF, ~1/3 of world ETF flow")
    gq = pd.read_csv(OUT / "gold_quarterly.csv", index_col=0)
    gq.index = pd.PeriodIndex(gq.index, freq="Q").to_timestamp(how="end")
    s4 = gq[["hoard", "tech", "jewellery"]].rolling(4).sum()
    add("World gold hoarded (bars, coins, ETFs, central banks)", "quarterly", "hoarding", s4["hoard"],
        "t/yr", good_up=False, yoy=100 * np.log(s4["hoard"] / s4["hoard"].shift(4)), note="4-quarter sum")
    add("World gold used in industry (technology)", "quarterly", "creation", s4["tech"], "t/yr",
        yoy=100 * np.log(s4["tech"] / s4["tech"].shift(4)), note="4-quarter sum")
    add("Weakness ratio (hoarded / industrial)", "quarterly", "hoarding", s4["hoard"] / s4["tech"], "",
        good_up=False, note="tonnes hoarded per tonne used")
    add("World gold jewellery", "quarterly", "hoarding", s4["jewellery"], "t/yr", good_up=None,
        yoy=100 * np.log(s4["jewellery"] / s4["jewellery"].shift(4)), note="adornment and, in Asia, savings")

    # Consumption: retail.py (Census advance retail sales, each category deflated by its CPI).
    rt = pd.read_csv(OUT / "retail_monthly.csv", index_col=0, parse_dates=True)
    rt.index = rt.index + pd.offsets.MonthEnd(0)
    add("Discretionary retail (restaurants, furniture, electronics, clothing, hobby)", "monthly",
        "consumption", rt["discretionary"], "$/person/mo", yoy=rt["discretionary_yoy"],
        note="store categories lose share to online over time")
    add("Necessities retail (groceries, gasoline, pharmacy)", "monthly", "consumption",
        rt["necessities"], "$/person/mo", yoy=rt["necessities_yoy"])
    add("Restaurants and bars", "monthly", "consumption", rt["restaurants"], "$/person/mo",
        yoy=rt["restaurants_yoy"])
    add("Retail mix (discretionary - necessities)", "monthly", "consumption", rt["mix"], "pts",
        note="falling = retreat to essentials")

    # California taxable sales (california.py; CDTFA, quarterly).
    cs = pd.read_csv(OUT / "california_statewide.csv", index_col=0)
    cs.index = pd.PeriodIndex(cs.index, freq="Q").to_timestamp(how="end")
    c4 = cs[["total", "discretionary", "business"]].rolling(4).sum()
    add("California taxable sales per resident (real)", "quarterly", "consumption", c4["total"], "$/yr",
        yoy=cs["total_yoy"], note="4-quarter sum; goods and restaurants, not services")
    add("California discretionary taxable sales per resident", "quarterly", "consumption",
        c4["discretionary"], "$/yr", yoy=cs["discretionary_yoy"])
    add("California business-outlet taxable sales per resident", "quarterly", "creation", c4["business"],
        "$/yr", yoy=cs["business_yoy"], note="manufacturers, wholesalers, contractors: business buying")
    cb = pd.read_csv(OUT / "california_breadth.csv", index_col=0)
    cb.index = pd.PeriodIndex(cb.index, freq="Q").to_timestamp(how="end")
    add("California counties with real taxable sales below a year ago", "quarterly", "consumption",
        cb["counties_contracting_pct"], "%", good_up=False, note="breadth: 95% in 2009, 91% in 2023")

    # California monthly pulse (california_fast.py): 4-5 months ahead of the quarterly rows above.
    cf = pd.read_csv(OUT / "california_fast.csv", index_col=0, parse_dates=True)
    cf.index = cf.index.where(cf.index <= pd.Timestamp.today(), pd.Timestamp.today().normalize())  # payments post mid-month
    add("California taxable sales implied by tax cash, per resident (real)", "monthly", "consumption",
        cf["implied_sales_pc"], "$/yr", yoy=cf["cash_yoy"], note="12-month sum; change is 3 months vs a year ago")
    add("California counties with local sales-tax payments below a year ago", "monthly", "consumption",
        cf["local_breadth"], "%", good_up=False, note="3-month sums; sales ~2 months earlier; lumpy")

    # California annual (cdtfa_annual.py): insurance premiums (tax / 2.35%) and alcohol.
    ci = pd.read_csv(OUT / "ca_insurance_annual.csv", index_col=0)
    ci.index = pd.to_datetime(ci.index.astype(str) + "-12-31")
    add("California fire & casualty premiums per resident (real)", "annual", "maintenance",
        ci["fire_casualty"], "$/yr", good_up=False, note="home, auto, business: cost of protecting what you own")
    add("California title insurance premiums per resident (real)", "annual", "delay", ci["title"], "$/yr",
        note="moves with home sales and refinancing")
    ca_alc = pd.read_csv(OUT / "ca_alcohol_annual.csv", index_col=0)
    ca_alc.index = pd.to_datetime(ca_alc.index.astype(str) + "-06-30")
    add("California spirits per resident", "annual", "hoarding", ca_alc["spirits"], "gal", good_up=False,
        note="fiscal years; 1.19 in 1996; part is canned cocktails replacing beer")
    return pd.DataFrame(r)


def main():
    pd.set_option("display.width", 220)
    pd.set_option("display.max_colwidth", 48)
    t = rows()
    order = {"daily": 0, "weekly": 1, "monthly": 2, "quarterly": 3, "annual": 4}
    t = t.sort_values(["freq", "class"], key=lambda s: s.map(order) if s.name == "freq" else s)
    print(t.to_string(index=False))
    OUT.mkdir(exist_ok=True)
    t.to_csv(OUT / "menagerie.csv", index=False)
    with open(OUT / "menagerie.md", "w") as f:
        f.write("| " + " | ".join(t.columns) + " |\n|" + "---|" * len(t.columns) + "\n")
        for _, row in t.iterrows():
            f.write("| " + " | ".join(str(v) for v in row.values) + " |\n")
    n = t.signal.value_counts()
    print(f"\n{n.get('better', 0)} better, {n.get('worse', 0)} worse, {n.get('neutral', 0)} neutral"
          f"  ->  out/menagerie.md")


if __name__ == "__main__":
    main()
