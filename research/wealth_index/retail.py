"""
retail.py: what people buy, split into NECESSITIES and DISCRETIONARY, in
real dollars per person (monthly, Census advance retail sales via FRED,
1992-). The consumption twin of the credit split in contraction.py.

In a contraction discretionary buying shrinks first; necessities hold in
dollars and shrink only in quantity. Each category is deflated by its own
CPI, so the lines are (roughly) quantities, per person, in 2024 dollars.

  necessities     groceries (food at home CPI), gasoline stations (gasoline CPI),
                  health and personal care stores (medical care commodities CPI)
  discretionary   restaurants and bars (food away from home CPI), furniture
                  (household furnishings CPI), electronics and appliances
                  (durables CPI), clothing (apparel CPI), sporting goods,
                  hobby, music and books (recreation CPI)
  other           general merchandise, nonstore (online), motor vehicles,
                  building materials, miscellaneous: mixed or credit-driven,
                  shown in the total only

mix = discretionary YoY - necessities YoY (points): falling = people
retreating to essentials.

Caveat: store categories lose share to online (nonstore) over decades,
electronics stores most. That drags the discretionary LEVEL down
structurally, so read year-on-year changes, not the long trend.

Run from this directory:  python retail.py
"""
from pathlib import Path

import numpy as np
import pandas as pd

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
CATS = {  # name: (retail series, CPI deflator, group)
    "groceries": ("RSGCS", "CUSR0000SAF11", "necessities"),
    "gasoline": ("RSGASS", "CUSR0000SETB01", "necessities"),
    "health": ("RSHPCS", "CUSR0000SAM1", "necessities"),
    "restaurants": ("RSFSDP", "CUSR0000SEFV", "discretionary"),
    "furniture": ("RSFHFS", "CUSR0000SAH3", "discretionary"),
    "electronics": ("RSEAS", "CUSR0000SAD", "discretionary"),
    "clothing": ("RSCCAS", "CPIAPPSL", "discretionary"),
    "sporting_hobby": ("RSSGHBMS", "CPIRECSL", "discretionary"),
    "general_merch": ("RSGMS", "CUSR0000SACL1", "other"),
    "nonstore": ("RSNSR", "CUSR0000SACL1", "other"),
    "vehicles": ("RSMVPD", "CUSR0000SETA01", "other"),
}


def load() -> pd.DataFrame:
    pop = fetch("POPTHM")                                    # thousands, monthly
    out = {}
    for name, (sid, cpi_id, _) in CATS.items():
        s, c = fetch(sid), fetch(cpi_id)
        c = c / c.loc["2024"].mean()
        out[name] = s / c.reindex(s.index) * 1e6 / (pop.reindex(s.index) * 1e3)   # real 2024 $/person/month
    tot, cpi = fetch("RSAFS"), fetch("CPIAUCSL")
    out["total"] = tot / (cpi / cpi.loc["2024"].mean()).reindex(tot.index) * 1e6 / (pop.reindex(tot.index) * 1e3)
    m = pd.DataFrame(out).dropna()
    for g in ("necessities", "discretionary"):
        m[g] = m[[k for k, v in CATS.items() if v[2] == g]].sum(axis=1)
    for c in list(CATS) + ["necessities", "discretionary", "total"]:
        m[f"{c}_yoy"] = 100 * np.log(m[c] / m[c].shift(12))
    m["mix"] = m.discretionary_yoy - m.necessities_yoy
    return m


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:8.1f}")
    m = load()
    OUT.mkdir(exist_ok=True)
    m.to_csv(OUT / "retail_monthly.csv")
    print("Real retail spending per person, 2024 $ per month (annual means):")
    a = m.groupby(m.index.year).mean()
    print(a[["necessities", "discretionary", "restaurants", "groceries", "gasoline", "total",
             "necessities_yoy", "discretionary_yoy", "mix"]].to_string())
    print("\nIn recessions (worst 12-month change, %):")
    for lab, s, e in (("2001", "2001-03", "2002-06"), ("2008-09", "2008-01", "2010-06"), ("2020", "2020-02", "2020-12")):
        x = m.loc[s:e]
        print(f"  {lab}: necessities {x.necessities_yoy.min():+.1f}, discretionary {x.discretionary_yoy.min():+.1f}, "
              f"restaurants {x.restaurants_yoy.min():+.1f}, mix low {x.mix.min():+.1f}")
    last = m.iloc[-1]
    print(f"\nLatest {m.index[-1]:%Y-%m}: necessities ${last.necessities:,.0f} ({last.necessities_yoy:+.1f}%), "
          f"discretionary ${last.discretionary:,.0f} ({last.discretionary_yoy:+.1f}%), mix {last.mix:+.1f}; "
          f"total ${last.total:,.0f} ({last.total_yoy:+.1f}%)")
    print("  by category YoY:", "  ".join(f"{k} {last[f'{k}_yoy']:+.1f}%" for k in CATS))
    chart(m)


def chart(m):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    rec = fetch("USREC").loc["1993":]
    fig, ax = plt.subplots(2, 1, figsize=(15, 9), sharex=True)
    for a in ax:
        for d, v in rec.items():
            if v > 0:
                a.axvspan(d, d + pd.offsets.MonthEnd(1), color="grey", alpha=0.2, lw=0)
    x = m.loc["1993":]
    ax[0].plot(x.index, x.necessities, label="necessities")
    ax[0].plot(x.index, x.discretionary, label="discretionary")
    ax[0].set_title("Real retail spending per person (2024 $ per month)")
    ax[0].legend(fontsize=8)
    ax[1].plot(x.index, x.necessities_yoy, label="necessities")
    ax[1].plot(x.index, x.discretionary_yoy, label="discretionary")
    ax[1].plot(x.index, x.mix, "k", lw=1.5, label="mix (discretionary - necessities)")
    ax[1].axhline(0, color="grey", lw=0.6)
    ax[1].set_ylim(-40, 40)
    ax[1].set_title("Change on a year earlier (%)")
    ax[1].legend(fontsize=8)
    fig.tight_layout()
    path = OUT / "retail.png"
    fig.savefig(path, dpi=100)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
