"""
housing.py: prototype of the absolute/relative wealth index, on housing.

Question: did house prices stop tracking income, and if so what took over?

Layer 1, an identity (no fitting): with P the house price, Y the median
earner's income, r the 30-year mortgage rate and A(r) the present value of
one dollar a month for 360 months at r,

    P = Y * A(r) * B          so   dlnP = dlnY + dlnA(r) + dlnB

B is the burden: the share of income one house's payment takes, up to a
constant. A rising A(r) is rate capitalization (the same income borrows
more). A rising B is buyers paying a bigger share of their income.

Layer 2, price against replacement cost: q = P / RC, where RC blends
construction-materials prices and wages 50/50. A rising q means the price
is rising faster than the cost of building: land and position value.

Layer 3, who holds it: owner-occupied real estate and the equity in it, by
wealth group and by age, from the Fed's Distributional Financial Accounts
(quarterly, 1989 on). Rental property owned by households sits in
"unincorporated business" there, not in real estate.

Data: FRED (public CSV) and the Fed DFA download. Run from this directory:
    python housing.py
Writes out/housing_*.png and prints the tables.
"""
from pathlib import Path

import numpy as np
import pandas as pd

from fred import fetch

OUT = Path(__file__).parent / "out"
DFA = Path(__file__).parent / "data" / "dfa"
LTV = 0.80          # loan-to-value for the payment calculation
ERAS = [("1979Q1", "1989Q4"), ("1989Q4", "1999Q4"), ("1999Q4", "2006Q2"),
        ("2006Q2", "2012Q1"), ("2012Q1", "2021Q4"), ("2021Q4", None)]


def quarterly(s: pd.Series, how: str = "mean") -> pd.Series:
    q = getattr(s.resample("QS"), how)()
    q.index = q.index.to_period("Q")
    return q


def annuity_factor(rate_pct: pd.Series, months: int = 360) -> pd.Series:
    """PV of $1/month for `months` at an annual rate in percent."""
    i = rate_pct / 1200.0
    return (1 - (1 + i) ** -months) / i


def assemble() -> pd.DataFrame:
    hpi = quarterly(fetch("USSTHPI"))              # FHFA all-transactions, repeat sales
    msp = quarterly(fetch("MSPUS"))                # median price, new homes sold
    wage = quarterly(fetch("LEU0252881500Q")) * 52  # median full-time earner, nominal $/yr
    rate = quarterly(fetch("MORTGAGE30US"))
    mat = quarterly(fetch("WPUSI012011"))          # construction materials PPI
    ahe = quarterly(fetch("AHETPI"))               # avg hourly earnings, prod. workers
    cpi = quarterly(fetch("CPIAUCSL"))
    rent = quarterly(fetch("CUSR0000SEHA"))        # CPI rent of primary residence
    own = quarterly(fetch("RHORUSQ156N"))          # homeownership rate
    starts = quarterly(fetch("HOUST"))
    hh = fetch("TTLHH").resample("QS").interpolate()
    hh.index = hh.index.to_period("Q")

    df = pd.concat({"hpi": hpi, "msp": msp, "wage": wage, "rate": rate,
                    "mat": mat, "ahe": ahe, "cpi": cpi, "rent": rent,
                    "own": own, "starts": starts, "hh": hh}, axis=1)
    df = df.loc["1979Q1":].dropna(subset=["hpi", "wage", "rate"])

    # Price level: the FHFA index, scaled to the median new-home price over
    # 2000. Repeat-sales gives the changes; the scaling only sets the units.
    scale = (df["msp"] / df["hpi"]).loc["2000Q1":"2000Q4"].mean()
    df["price"] = df["hpi"] * scale
    df["A"] = annuity_factor(df["rate"])
    # Monthly payment on an LTV loan, as a share of the median earner's income.
    df["pti"] = (LTV * df["price"] / df["A"]) * 12 / df["wage"]
    df["burden"] = df["price"] / (df["wage"] * df["A"])
    df["rc"] = np.sqrt(df["mat"] * df["ahe"])       # replacement-cost proxy
    df["q"] = df["price"] / df["rc"]
    df["price_to_wage"] = df["price"] / df["wage"]
    df["rent_to_wage"] = df["rent"] / df["wage"]
    df["starts_per_1k_hh"] = df["starts"] / df["hh"]
    return df


def eras(df: pd.DataFrame) -> pd.DataFrame:
    """Exact split of dlnP into income, rate capitalization and burden."""
    rows = []
    for a, b in ERAS:
        b = b or str(df.index[-1])
        x, y = df.loc[a], df.loc[b]
        d = {k: np.log(y[k] / x[k]) for k in ("price", "wage", "A", "burden", "rc", "q")}
        rows.append({
            "era": f"{a}-{b}",
            "price": d["price"], "income": d["wage"], "rate_cap": d["A"],
            "burden": d["burden"], "check": d["price"] - d["wage"] - d["A"] - d["burden"],
            "build_cost": d["rc"], "land_position": d["q"],
            "pti_from": x["pti"], "pti_to": y["pti"],
        })
    return pd.DataFrame(rows).set_index("era")


def dfa_housing() -> pd.DataFrame:
    """Owner-occupied real estate and equity shares by wealth group and age."""
    def load(name):
        d = pd.read_csv(DFA / name)
        d["Date"] = pd.PeriodIndex(d["Date"].str.replace(":", ""), freq="Q")
        d["equity"] = d["Real estate"] - d["Home mortgages"]
        return d

    w = load("dfa-networth-levels.csv")
    re = w.pivot(index="Date", columns="Category", values="Real estate")
    eq = w.pivot(index="Date", columns="Category", values="equity")
    nw = w.pivot(index="Date", columns="Category", values="Net worth")
    a = load("dfa-age-levels.csv")
    re_age = a.pivot(index="Date", columns="Category", values="Real estate")
    eq_age = a.pivot(index="Date", columns="Category", values="equity")

    top1 = ["TopPt1", "RemainingTop1"]
    out = pd.DataFrame({
        "re_share_bottom50": re["Bottom50"] / re.sum(axis=1),
        "re_share_top10": re[top1 + ["Next9"]].sum(axis=1) / re.sum(axis=1),
        "eq_share_bottom50": eq["Bottom50"] / eq.sum(axis=1),
        "eq_share_top10": eq[top1 + ["Next9"]].sum(axis=1) / eq.sum(axis=1),
        "nw_share_top1": nw[top1].sum(axis=1) / nw.sum(axis=1),
        "nw_share_bottom50": nw["Bottom50"] / nw.sum(axis=1),
        "re_share_under40": re_age["ageunder40"] / re_age.sum(axis=1),
        "eq_share_under40": eq_age["ageunder40"] / eq_age.sum(axis=1),
        "eq_share_55plus": eq_age[["age55to69", "age70plus"]].sum(axis=1) / eq_age.sum(axis=1),
    })
    return out


def chart(df: pd.DataFrame, era_tbl: pd.DataFrame, dist: pd.DataFrame) -> Path:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    OUT.mkdir(exist_ok=True)
    t = df.index.to_timestamp()
    fig, ax = plt.subplots(2, 2, figsize=(14, 9))

    # 1. Cumulative log contributions since 1979.
    a = ax[0, 0]
    base = df.iloc[0]
    for col, label in (("price", "house price"), ("wage", "median earnings"),
                       ("A", "rate capitalization A(r)"), ("burden", "burden")):
        a.plot(t, np.log(df[col] / base[col]), label=label)
    a.axhline(0, color="grey", lw=0.5)
    a.set_title("ln change since 1979 (price = earnings + rate cap. + burden)")
    a.legend(fontsize=8)

    # 2. Burden and price against replacement cost.
    a = ax[0, 1]
    a.plot(t, df["pti"] * 100, label="payment / median earnings, %")
    a.set_ylabel("% of median earnings")
    a2 = a.twinx()
    a2.plot(t, df["q"] / df["q"].iloc[0], color="tab:red", label="price / replacement cost (1979=1)")
    a2.plot(t, df["price_to_wage"] / df["price_to_wage"].iloc[0], color="tab:green",
            label="price / earnings (1979=1)")
    a.set_title("Burden of buying, and price above the cost of building")
    h1, l1 = a.get_legend_handles_labels()
    h2, l2 = a2.get_legend_handles_labels()
    a.legend(h1 + h2, l1 + l2, fontsize=8, loc="upper left")

    # 3. Who holds owner-occupied housing equity.
    a = ax[1, 0]
    td = dist.index.to_timestamp()
    for col, label in (("eq_share_bottom50", "bottom 50% (wealth)"),
                       ("eq_share_top10", "top 10% (wealth)"),
                       ("eq_share_under40", "under 40 (age)"),
                       ("eq_share_55plus", "55 and over (age)")):
        a.plot(td, dist[col] * 100, label=label)
    a.set_title("Share of owner-occupied housing equity held, %")
    a.legend(fontsize=8)

    # 4. Era decomposition.
    a = ax[1, 1]
    parts = era_tbl[["income", "rate_cap", "burden"]]
    bottom_pos = np.zeros(len(parts))
    bottom_neg = np.zeros(len(parts))
    x = np.arange(len(parts))
    for col, colr in zip(parts.columns, ("tab:green", "tab:blue", "tab:red")):
        v = parts[col].values
        a.bar(x, np.where(v > 0, v, 0), bottom=bottom_pos, color=colr, label=col)
        a.bar(x, np.where(v < 0, v, 0), bottom=bottom_neg, color=colr)
        bottom_pos += np.where(v > 0, v, 0)
        bottom_neg += np.where(v < 0, v, 0)
    a.plot(x, era_tbl["price"], "ko", label="price (total)")
    a.set_xticks(x, [e.replace("-", "\n") for e in era_tbl.index], fontsize=7)
    a.axhline(0, color="grey", lw=0.5)
    a.set_title("ln change in house price by era, split exactly")
    a.legend(fontsize=8)

    fig.tight_layout()
    path = OUT / "housing_overview.png"
    fig.savefig(path, dpi=110)
    return path


def main():
    pd.set_option("display.width", 160)
    pd.set_option("display.float_format", lambda v: f"{v:8.3f}")
    df = assemble()
    era_tbl = eras(df)
    dist = dfa_housing()
    print(f"Quarters: {df.index[0]} .. {df.index[-1]}  ({len(df)})\n")
    print("Era decomposition of ln house price (income + rate_cap + burden = price;")
    print("build_cost + land_position = price). pti = payment / median earnings.\n")
    print(era_tbl.to_string())
    print("\nOwnership (DFA), selected quarters:\n")
    pick = [p for p in dist.index if p.quarter == 4 and p.year % 5 == 4] + [dist.index[-1]]
    print(dist.loc[pick].to_string())
    print(f"\nchart: {chart(df, era_tbl, dist)}")
    df.to_csv(OUT / "housing_quarterly.csv")
    dist.to_csv(OUT / "housing_dfa_shares.csv")


if __name__ == "__main__":
    main()
