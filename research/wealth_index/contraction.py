"""
contraction.py: high-frequency, ABSOLUTE measures of economic contraction.

Why absolute: if wages, credit and prices all move back together, every
ratio can stay flat while the economy shrinks. So each line here is a REAL
amount PER PERSON (CPI-deflated, divided by population), compared with the
same days a year earlier. A gold-denominated version is to follow (daily GLD
from the paper Gateway on descartes).

Lines:
  wage bill (DAILY)   federal income and payroll taxes WITHHELD from pay,
                      Daily Treasury Statement (fiscaldata.treasury.gov):
                      "Withheld Income and Employment Taxes" (Federal Tax
                      Deposits table, 2005-10 .. 2023-02-13), then "Taxes -
                      Withheld Individual/FICA" (operating-cash table,
                      2023-02-14 ..). Rolling 20 business days, $ millions.
                      Tax-law changes move it without any change in wages
                      (the 2018 withholding cut is the big one).
  growth credit       WEEKLY, Fed H.8, all commercial banks: C&I loans
                      (TOTCI), plus construction & land development loans
                      (CLDACBW027SBOG) from 2015.
  maintenance credit  WEEKLY, H.8: credit cards & other revolving
                      (CCLACBW027SBOG) + other consumer loans
                      (CLSACBW027SBOG minus cards), from mid-2000.
  credit mix          real YoY growth of growth credit minus that of
                      maintenance credit: > 0 credit is going to growth,
                      < 0 to sustaining consumption.
  price of growth     DAILY Baa corporate spread over 10-year Treasuries
  credit              (BAA10Y).
  contraction count   WEEKLY: how many absolute real per-person lines are
                      below a year earlier (wage bill, growth credit). Both
                      down = the "everything moves back" case.

Run from this directory:  python contraction.py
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
TRE = HERE / "data" / "treasury"
DTS = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/dts"
SOURCES = [
    ("old.json", "federal_tax_deposits", "tax_deposit_type", "Withheld Income and Employment Taxes",
     "tax_deposit_today_amt"),
    ("new.json", "deposits_withdrawals_operating_cash", "transaction_catg",
     "Taxes - Withheld Individual/FICA", "transaction_today_amt"),
]


def withheld(refresh: bool = False) -> pd.Series:
    """Daily withheld taxes, $ millions, both DTS tables spliced."""
    TRE.mkdir(parents=True, exist_ok=True)
    parts = []
    for fname, table, field, value, amt in SOURCES:
        path = TRE / fname
        # The old table ended 2023-02-13 and never changes; the live one gains a row every
        # business day, so refresh it when the cache is more than a day old.
        live = fname == "new.json"
        stale = live and path.exists() and time.time() - path.stat().st_mtime > 86400
        if refresh or stale or not path.exists():
            q = (f"{DTS}/{table}?filter={field}:eq:{urllib.request.quote(value)}"
                 f"&fields=record_date,{amt}&sort=record_date&page%5Bsize%5D=10000")
            path.write_bytes(urllib.request.urlopen(q, timeout=300).read())
        d = pd.DataFrame(json.loads(path.read_text())["data"])
        parts.append(pd.Series(d[amt].astype(float).values, index=pd.to_datetime(d.record_date)))
    s = pd.concat(parts).sort_index()
    return s[~s.index.duplicated(keep="last")]


def daily_from_monthly(s: pd.Series, idx: pd.DatetimeIndex) -> pd.Series:
    """Monthly series (dated the 1st) interpolated onto daily dates, carried
    forward past the last release."""
    m = s.copy()
    m.index = m.index + pd.Timedelta(days=14)            # mid-month
    full = m.reindex(m.index.union(idx)).interpolate("time").ffill().bfill()
    return full.reindex(idx)


def yoy(s: pd.Series, days: int = 364) -> pd.Series:
    """Change against the value 52 weeks earlier (same weekday), log %."""
    prev = s.reindex(s.index - pd.Timedelta(days=days)).values
    return pd.Series(100 * np.log(s.values / prev), index=s.index)


# One-week jumps in the H.8 levels that are bookkeeping, not lending (found
# by scanning for weekly moves >1% and >6x the series' typical change):
#   2003-11-05, 2003-12-17  card/consumer reclassification
#   2010-03-31              FAS 166/167: securitized cards back on balance
#                           sheets (cards +70% in one week)
#   2013-11-20              card portfolio move (-2.7%)
#   2017-10-18, 2018-04-04  C&I, cards and consumer jump together: panel change
#   2025-01-01              reporting reclassification (C&I -4.9%, cards -3.8%)
# March-April 2020 C&I is NOT adjusted: the credit-line drawdowns were real.
BREAKS = {
    "TOTCI": ["2017-10-18", "2018-04-04", "2025-01-01"],
    "CCLACBW027SBOG": ["2003-11-05", "2010-03-31", "2013-11-20", "2017-10-18", "2018-04-04", "2025-01-01"],
    "CLSACBW027SBOG": ["2003-11-05", "2003-12-17", "2010-03-31", "2013-11-20", "2017-10-18",
                       "2018-04-04", "2025-01-01"],
    "CLDACBW027SBOG": [],
}


def break_adjusted(sid: str) -> pd.Series:
    """Level with each break week's change replaced by the median change of
    the 8 weeks before it, rebuilt backwards from the latest actual level."""
    s = fetch(sid)
    d = np.log(s).diff()
    for b in BREAKS.get(sid, []):
        t = pd.Timestamp(b)
        if t in d.index:
            d.loc[t] = d.loc[:t].iloc[-9:-1].median()
    lvl = np.exp(d.fillna(0).cumsum())
    return lvl * (s.iloc[-1] / lvl.iloc[-1])


def build():
    cpi_m, pop_m = fetch("CPIAUCSL"), fetch("POPTHM")
    # Wage bill: 20-business-day rolling sum, then real per person.
    w = withheld()
    w20 = w.rolling(20).sum().dropna()
    defl = daily_from_monthly(cpi_m, w20.index) / cpi_m.iloc[-1]
    pop = daily_from_monthly(pop_m, w20.index)
    wage = (w20 / defl / pop).rename("wage_real_pc")
    # Daily series on a calendar index so "52 weeks earlier" exists.
    cal = pd.date_range(wage.index.min(), wage.index.max(), freq="D")
    wage_cal = wage.reindex(cal).ffill()
    wage_yoy = yoy(wage_cal).reindex(wage.index).rename("wage_yoy")

    # Weekly credit (H.8 values are $ billions, Wednesdays).
    ci, cards, cons = (break_adjusted("TOTCI"), break_adjusted("CCLACBW027SBOG"),
                       break_adjusted("CLSACBW027SBOG"))
    constr = break_adjusted("CLDACBW027SBOG")
    wk = pd.concat({"ci": ci, "cards": cards, "cons": cons, "constr": constr}, axis=1)
    wk = wk.loc["2000-06-28":]
    wk["other_cons"] = wk.cons - wk.cards
    wk["growth"] = wk.ci + wk.constr.fillna(0)
    wk["maint"] = wk.cards + wk.other_cons
    deflw = daily_from_monthly(cpi_m, wk.index) / cpi_m.iloc[-1]
    popw = daily_from_monthly(pop_m, wk.index)
    for c in ("ci", "growth", "maint", "cards"):
        wk[f"{c}_real_pc"] = wk[c] / deflw / popw * 1e6          # $ per person
        wk[f"{c}_yoy"] = yoy(wk[f"{c}_real_pc"].reindex(
            pd.date_range(wk.index.min(), wk.index.max(), freq="D")).ffill()).reindex(wk.index)
    # From 2015 the growth line includes construction loans; compare like with
    # like across the 2015 join by using C&I alone for the long history.
    wk["growth_long_yoy"] = wk["ci_yoy"]
    wk["mix"] = wk["growth_long_yoy"] - wk["maint_yoy"]

    spread = fetch("BAA10Y").rename("baa_spread")

    # Contraction count, weekly: wage bill and growth credit, each below a year
    # earlier. The count uses a 60-business-day wage window: the 20-day line
    # (kept for display) flips sign day to day on deposit timing alone.
    w60 = w.rolling(60).sum().dropna()
    wage60 = w60 / (daily_from_monthly(cpi_m, w60.index) / cpi_m.iloc[-1]) / daily_from_monthly(pop_m, w60.index)
    cal60 = pd.date_range(wage60.index.min(), wage60.index.max(), freq="D")
    wage60_yoy = yoy(wage60.reindex(cal60).ffill()).reindex(wage60.index)
    wage_w = wage60_yoy.resample("W-WED").last().reindex(wk.index, method="ffill")
    cnt = pd.DataFrame({"wage": wage_w < 0, "growth_credit": wk["growth_long_yoy"] < 0})
    valid = pd.concat([wage_w, wk["growth_long_yoy"]], axis=1).notna().all(axis=1)
    wk["contraction_count"] = cnt.sum(axis=1).where(valid)
    wk["wage_yoy"] = wage_w
    return wage, wage_yoy, wk, spread


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:7.2f}")
    wage, wage_yoy, wk, spread = build()
    OUT.mkdir(exist_ok=True)
    pd.concat([wage, wage_yoy], axis=1).to_csv(OUT / "contraction_daily.csv")
    wk.to_csv(OUT / "contraction_weekly.csv")

    j = wage_yoy.loc["2023-01-15":"2023-04-15"].resample("W").last()
    print("Splice check, wage-bill YoY across the 2023-02-13 table change (no step expected):")
    print(j.round(1).to_string())

    print("\nYearly snapshot (annual means):")
    yr = pd.DataFrame({
        "wage bill YoY %": wage_yoy.groupby(wage_yoy.index.year).mean(),
        "C&I credit YoY %": wk.growth_long_yoy.groupby(wk.index.year).mean(),
        "maint credit YoY %": wk.maint_yoy.groupby(wk.index.year).mean(),
        "mix (growth - maint)": wk.mix.groupby(wk.index.year).mean(),
        "Baa spread": spread.groupby(spread.index.year).mean(),
        "weeks both falling": wk.contraction_count.eq(2).groupby(wk.index.year).sum(),
    }).loc[2006:]
    print(yr.to_string())

    print("\nLatest readings:")
    print(f"  wage bill YoY (20 bd, real per person): {wage_yoy.dropna().iloc[-1]:+.1f}%  "
          f"as of {wage_yoy.dropna().index[-1].date()}")
    last = wk.dropna(subset=["growth_long_yoy", "maint_yoy"]).iloc[-1]
    print(f"  C&I credit YoY {last.growth_long_yoy:+.1f}%, growth incl. construction "
          f"{last.growth_yoy:+.1f}%, maintenance {last.maint_yoy:+.1f}% (cards {last.cards_yoy:+.1f}%), "
          f"mix {last.mix:+.1f}  as of {last.name.date()}")
    print(f"  Baa spread {spread.iloc[-1]:.2f}  as of {spread.index[-1].date()}")
    chart(wage_yoy, wk, spread)


def chart(wage_yoy, wk, spread):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    rec = fetch("USREC")
    fig, ax = plt.subplots(4, 1, figsize=(15, 13), sharex=True)
    for a in ax:
        for d, v in rec.loc["2005":].items():
            if v > 0:
                a.axvspan(d, d + pd.offsets.MonthEnd(1), color="grey", alpha=0.2, lw=0)
        a.axhline(0, color="grey", lw=0.6)
    ax[0].plot(wage_yoy.index, wage_yoy.rolling(5).mean(), lw=0.8)
    for a0, a1, lab in (("2018-01-01", "2018-12-31", "2018: withholding cut (tax law)"),
                        ("2023-01-01", "2023-12-31", "2023: brackets indexed ~7% (tax law)")):
        ax[0].axvspan(pd.Timestamp(a0), pd.Timestamp(a1), color="orange", alpha=0.15, label=lab)
    ax[0].set_title("Wage bill: withheld taxes, 20 business days, real per person, % vs a year earlier (daily)")
    ax[0].legend(fontsize=8)
    ax[0].set_ylim(-25, 25)
    ax[1].plot(wk.index, wk.growth_long_yoy, label="growth credit (C&I loans)")
    ax[1].plot(wk.index, wk.maint_yoy, label="maintenance credit (cards + other consumer)")
    ax[1].axvspan(pd.Timestamp("2020-03-01"), pd.Timestamp("2021-12-31"), color="orange", alpha=0.12,
                  label="2020-21: credit-line drawdowns and PPP, not growth")
    ax[1].set_title("Bank credit, break-adjusted, real per person, % vs a year earlier (weekly)")
    ax[1].legend(fontsize=8)
    ax[2].fill_between(wk.index, wk.mix, 0, where=wk.mix >= 0, color="tab:green", alpha=0.5, label="to growth")
    ax[2].fill_between(wk.index, wk.mix, 0, where=wk.mix < 0, color="tab:red", alpha=0.5, label="to maintenance")
    ax[2].set_title("Credit mix: growth minus maintenance credit growth (points)")
    ax[2].legend(fontsize=8)
    s = spread.loc["2005":]
    ax[3].plot(s.index, s, color="tab:purple", lw=0.8, label="Baa spread (daily)")
    a3 = ax[3].twinx()
    a3.step(wk.index, wk.contraction_count, where="post", color="black", lw=1, label="lines falling (of 2)")
    a3.set_ylim(-0.1, 2.5)
    ax[3].set_title("Price of growth credit, and contraction count")
    h1, l1 = ax[3].get_legend_handles_labels()
    h2, l2 = a3.get_legend_handles_labels()
    ax[3].legend(h1 + h2, l1 + l2, fontsize=8, loc="upper left")
    fig.tight_layout()
    path = OUT / "contraction.png"
    fig.savefig(path, dpi=100)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
