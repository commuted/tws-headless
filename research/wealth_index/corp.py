"""
corp.py: what corporate borrowing is used FOR (Fed Financial Accounts, Z.1,
nonfinancial corporate business, quarterly, $ millions SAAR, via FRED).

A company pays for capital spending first from internal funds (retained
profits + depreciation). Borrowing is NEEDED for growth only to the extent
capital spending exceeds internal funds: the FINANCING GAP. Debt raised
beyond the gap funds something else, chiefly buybacks and financial assets.

  capex           BOGZ1FA105050005Q  total capital expenditures
  internal        BOGZ1FA106000105Q  gross saving incl. foreign earnings
                                     retained abroad, less net capital transfers
  gap             capex - internal   (> 0: outside money needed for investment)
  net_debt        BOGZ1FA104104005Q  debt securities + loans, net raised
  net_bonds       BOGZ1FA103163005Q  corporate bonds, net raised
  net_equity      NCBCEBQ027S        net equity issued (< 0: net buybacks)

  growth share of debt    max(gap, 0) / net_debt: how much of the new debt
                          investment actually needed
  buyback share of debt   max(-net_equity, 0) / net_debt
  payout financed by debt net_debt - max(gap, 0) (what debt paid for beyond
                          investment)

Absolute lines (real 2024-$ per person, % vs a year earlier, 4-quarter sums):
capex, net bonds, buybacks.

Run from this directory:  python corp.py
"""
from pathlib import Path

import numpy as np
import pandas as pd

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
IDS = {"capex": "BOGZ1FA105050005Q", "internal": "BOGZ1FA106000105Q",
       "net_debt": "BOGZ1FA104104005Q", "net_bonds": "BOGZ1FA103163005Q",
       "net_equity": "NCBCEBQ027S"}


def load() -> pd.DataFrame:
    q = pd.DataFrame({k: fetch(v) for k, v in IDS.items()}) / 1000      # $ bn SAAR
    q = q.dropna()
    q["gap"] = q.capex - q.internal
    q["buybacks"] = (-q.net_equity).clip(lower=0)
    q["debt_for_growth"] = q.gap.clip(lower=0)
    q["debt_beyond_growth"] = q.net_debt - q.debt_for_growth
    pos = q.net_debt > 0
    q["growth_share_of_debt"] = np.where(pos, 100 * np.minimum(q.debt_for_growth, q.net_debt) / q.net_debt, np.nan)
    q["buyback_share_of_debt"] = np.where(pos, 100 * q.buybacks / q.net_debt, np.nan)
    # Real per person (2024 $), from SAAR $ bn.
    cpi, pop = fetch("CPIAUCSL"), fetch("POPTHM")
    cpi_q = cpi.resample("QS").mean()
    pop_q = pop.resample("QS").mean()
    f = (cpi_q.loc["2024"].mean() / cpi_q).reindex(q.index) * 1e9 / (pop_q.reindex(q.index) * 1e3)
    for c in ("capex", "net_bonds", "buybacks", "internal"):
        q[f"{c}_real_pc"] = q[c] * f
        q[f"{c}_yoy"] = 100 * np.log(q[f"{c}_real_pc"] / q[f"{c}_real_pc"].shift(4))
    return q


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:8.1f}")
    q = load()
    OUT.mkdir(exist_ok=True)
    q.to_csv(OUT / "corp_quarterly.csv")
    a = q.groupby(q.index.year).mean().loc[1990:]
    print("Nonfinancial corporations, annual mean of quarters ($ bn, annual rate):")
    print(a[["capex", "internal", "gap", "net_debt", "net_bonds", "buybacks",
             "growth_share_of_debt", "buyback_share_of_debt"]].to_string())
    print("\nReal per person (2024 $), annual mean:")
    print(a[["capex_real_pc", "net_bonds_real_pc", "buybacks_real_pc", "capex_yoy"]].loc[2000:].to_string())
    last = q.iloc[-1]
    print(f"\nLatest quarter {q.index[-1].date()}: capex {last.capex:,.0f}, internal funds {last.internal:,.0f}, "
          f"gap {last.gap:+,.0f}, net debt {last.net_debt:,.0f} (bonds {last.net_bonds:,.0f}), "
          f"net equity {last.net_equity:+,.0f}  [$ bn SAAR]")
    chart(q)


def chart(q):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    q = q.loc["1985":]
    rec = fetch("USREC")
    fig, ax = plt.subplots(3, 1, figsize=(15, 11), sharex=True)
    for a in ax:
        for d, v in rec.loc["1985":].items():
            if v > 0:
                a.axvspan(d, d + pd.offsets.MonthEnd(1), color="grey", alpha=0.2, lw=0)
        a.axhline(0, color="grey", lw=0.6)
    sm = q.rolling(4).mean()
    ax[0].plot(sm.index, sm.capex, label="capital spending")
    ax[0].plot(sm.index, sm.internal, label="internal funds")
    ax[0].fill_between(sm.index, sm.capex, sm.internal, where=sm.capex > sm.internal, color="tab:orange",
                       alpha=0.3, label="financing gap (outside money needed)")
    ax[0].set_title("Nonfinancial corporations: investment vs internally generated funds ($ bn/yr, 4q avg)")
    ax[0].legend(fontsize=8)
    ax[1].plot(sm.index, sm.net_debt, label="net debt raised (bonds + loans)")
    ax[1].plot(sm.index, sm.debt_for_growth, label="of which needed for investment (gap)")
    ax[1].plot(sm.index, sm.buybacks, label="net buybacks")
    ax[1].set_title("What the borrowing paid for ($ bn/yr, 4q avg)")
    ax[1].legend(fontsize=8)
    ax[2].plot(sm.index, sm.capex_real_pc, label="capital spending")
    ax[2].plot(sm.index, sm.net_bonds_real_pc, label="net bonds issued")
    ax[2].plot(sm.index, sm.buybacks_real_pc, label="net buybacks")
    ax[2].set_title("Absolute: real 2024 $ per person per year (4q avg)")
    ax[2].legend(fontsize=8)
    fig.tight_layout()
    path = OUT / "corp.png"
    fig.savefig(path, dpi=100)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
