"""
excise.py: federal excise tax deposits, DAILY (Treasury Daily Treasury
Statement, 2005-10 on), with the monthly split by trust fund.

Most federal excise is levied per unit: 18.4 cents a gallon of gasoline,
24.4 cents of diesel (unchanged since 1993), per pack, per gallon of beer and
spirits. So excise dollars track physical VOLUME, roughly. Exceptions: air
tickets (7.5% of the fare) and a few others are ad valorem.

  daily       DTS excise deposits: "Excise Taxes" in the old federal tax
              deposit table to 2023-02-13, then "Taxes - Miscellaneous
              Excise" in the operating cash table (checked at the seam).
              Firms deposit twice a month and some taxes fall once a year
              (heavy vehicle use tax in Aug-Sep, the insurance research fee in
              July), so daily values are lumpy: the line is a rolling 60
              business-day sum, compared with the same window a year earlier.
              Not deflated (mostly per-unit taxes); per person.
  monthly     Monthly Treasury Statement table 4, excise receipts by fund:
              Highway Trust Fund (motor fuels, trucks, tires), Airport and
              Airway Trust Fund (air travel; deflated by the airline fare CPI),
              Miscellaneous (alcohol, tobacco, other). Trust fund amounts are
              Treasury's estimates, corrected later, so they're lumpy too:
              shown as 12-month sums.

Caveats: rate changes break the volume reading. The big ones: the 2009
tobacco tax increase (cigarettes 39 -> 101 cents a pack), the 2010-2019
medical device tax, the airline tax holiday (Apr-Dec 2020, CARES Act).
Compare like with like around those.

Run from this directory:  python excise.py
"""
import json
import urllib.request
from pathlib import Path

import numpy as np
import pandas as pd

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
TRE = HERE / "data" / "treasury"
API = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting"
SOURCES = [  # file, table, filter field, value, amount field
    ("excise_old.json", "dts/federal_tax_deposits", "tax_deposit_type", "Excise Taxes", "tax_deposit_today_amt"),
    ("excise_new.json", "dts/deposits_withdrawals_operating_cash", "transaction_catg",
     "Taxes - Miscellaneous Excise", "transaction_today_amt"),
]
SEAM = pd.Timestamp("2023-02-14")
MTS_FUNDS = {"Highway Trust Fund": "highway", "Airport and Airway Trust Fund": "airport",
             "Miscellaneous Excise Taxes": "misc", "Total -- Excise Taxes": "total"}


def _stale(p: Path, days=1):
    import time
    return not p.exists() or time.time() - p.stat().st_mtime > days * 86400


def daily(refresh=False) -> pd.Series:
    """Daily excise deposits, $ millions."""
    TRE.mkdir(parents=True, exist_ok=True)
    parts = []
    for fname, table, field, value, amt in SOURCES:
        path = TRE / fname
        live = "new" in fname
        if refresh or not path.exists() or (live and _stale(path)):
            rows, page = [], 1
            while True:
                q = (f"{API}/{table}?filter={field}:eq:{urllib.request.quote(value)}"
                     f"&fields=record_date,{amt}&sort=record_date&page%5Bsize%5D=10000&page%5Bnumber%5D={page}")
                d = json.loads(urllib.request.urlopen(q, timeout=300).read())
                rows += d["data"]
                if page >= d["meta"]["total-pages"]:
                    break
                page += 1
            path.write_text(json.dumps({"data": rows}))
        d = pd.DataFrame(json.loads(path.read_text())["data"])
        s = pd.Series(pd.to_numeric(d[amt], errors="coerce").values, index=pd.to_datetime(d.record_date))
        parts.append(s.groupby(level=0).sum())
    s = pd.concat(parts).sort_index()
    return s[~s.index.duplicated(keep="last")].dropna()


def monthly(refresh=False) -> pd.DataFrame:
    """MTS table 4 excise receipts by fund, $ millions per month (net)."""
    path = TRE / "mts_excise.json"
    if refresh or _stale(path, 7):
        rows, page = [], 1
        flt = "classification_desc:in:(" + ",".join(urllib.request.quote(k) for k in MTS_FUNDS) + ")"
        while True:
            q = (f"{API}/mts/mts_table_4?filter={flt}&fields=record_date,classification_desc,parent_id,"
                 f"current_month_net_rcpt_amt&sort=record_date&page%5Bsize%5D=10000&page%5Bnumber%5D={page}")
            d = json.loads(urllib.request.urlopen(q, timeout=300).read())
            rows += d["data"]
            if page >= d["meta"]["total-pages"]:
                break
            page += 1
        path.write_text(json.dumps({"data": rows}))
    d = pd.DataFrame(json.loads(path.read_text())["data"])
    d["v"] = pd.to_numeric(d.current_month_net_rcpt_amt, errors="coerce") / 1e6
    d["k"] = d.classification_desc.map(MTS_FUNDS)
    # "Highway Trust Fund" etc. also appear under other parents (e.g. outlays sections); keep the
    # excise block: the one whose rows sum to the excise total most closely is the largest per date.
    p = d.pivot_table(index="record_date", columns="k", values="v", aggfunc="max")
    p.index = pd.to_datetime(p.index).to_period("M").to_timestamp()
    return p.sort_index()


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:9.1f}")
    s = daily()
    pop = fetch("POPTHM")
    popd = pop.resample("D").interpolate().reindex(s.index, method="ffill")
    r60 = s.rolling(60).sum()
    out = pd.DataFrame({"excise_m": s, "excise_60bd": r60})
    out["excise_60bd_pc"] = r60 * 1e6 / (popd * 1e3)                     # $ per person per 60 business days
    prev = out.excise_60bd_pc.reindex(out.index - pd.Timedelta(days=364), method="nearest",
                                      tolerance=pd.Timedelta(days=4)).values
    out["excise_yoy"] = 100 * np.log(out.excise_60bd_pc / prev)
    # The seam: average daily deposit in the 120 business days either side.
    before, after = s[s.index < SEAM].tail(120).mean(), s[s.index >= SEAM].head(120).mean()
    print(f"Daily excise deposits {s.index[0].date()} to {s.index[-1].date()} ({len(s)} days). "
          f"Seam 2023-02-14: mean ${before:,.0f}M/day before, ${after:,.0f}M after")
    ann = s.groupby(s.index.year).sum() / 1000
    print("Excise deposits, $bn per calendar year:", "  ".join(f"{y} {v:.0f}" for y, v in ann.items()))
    OUT.mkdir(exist_ok=True)
    out.to_csv(OUT / "excise_daily.csv")

    m = monthly()
    cpi = fetch("CPIAUCSL")
    air_cpi = fetch("CUSR0000SETG01")
    popm = pop.reindex(m.index)
    m12 = m.rolling(12).sum()
    res = pd.DataFrame({
        "highway_pc": m12.highway * 1e6 / (popm * 1e3),                 # nominal: per-gallon taxes
        "airport_real_pc": m12.airport * 1e6 / (popm * 1e3) / (air_cpi / air_cpi.loc["2024"].mean()).reindex(m.index),
        "misc_pc": m12.misc * 1e6 / (popm * 1e3),
        "total_pc": m12.total * 1e6 / (popm * 1e3),
    })
    for c in list(res.columns):
        res[c.replace("_pc", "_yoy")] = 100 * np.log(res[c] / res[c].shift(12))
    res.to_csv(OUT / "excise_monthly.csv")
    print("\nExcise by fund, 12-month sums, $ per person (air: real 2024 fares), December of each year:")
    print(res[res.index.month == 12][["highway_pc", "airport_real_pc", "misc_pc", "total_pc"]].loc["2008":].to_string())

    print("\nDaily line, 60-business-day excise per person, change on a year earlier (%), recessions and now:")
    for lab, a, b in (("2008-09", "2008-06", "2010-06"), ("2020", "2020-03", "2021-03")):
        x = out.excise_yoy.loc[a:b].dropna()
        print(f"  {lab}: low {x.min():+.1f}% on {x.idxmin().date()}")
    last = out.dropna().iloc[-1]
    print(f"  latest {out.dropna().index[-1].date()}: ${last.excise_60bd_pc:,.2f} per person per 60 bd, "
          f"{last.excise_yoy:+.1f}% on a year earlier")
    chart(out, res)


def chart(out, res):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    rec = fetch("USREC").loc["2005":]
    fig, ax = plt.subplots(2, 1, figsize=(15, 9), sharex=True)
    for a in ax:
        for d, v in rec.items():
            if v > 0:
                a.axvspan(d, d + pd.offsets.MonthEnd(1), color="grey", alpha=0.2, lw=0)
    ax[0].plot(out.index, out.excise_yoy, lw=0.8)
    ax[0].plot(out.index, out.excise_yoy.rolling(60).mean(), "k", lw=1.5)
    ax[0].axhline(0, color="grey", lw=0.6)
    ax[0].set_ylim(-60, 60)
    ax[0].set_title("Daily: federal excise deposits, 60-business-day sum per person, % vs a year earlier")
    for c, lab in (("highway_yoy", "highway (motor fuel)"), ("airport_real_yoy", "air travel (real)"),
                   ("misc_yoy", "misc (alcohol, tobacco, other)")):
        ax[1].plot(res.index, res[c], label=lab)
    ax[1].axhline(0, color="grey", lw=0.6)
    ax[1].set_ylim(-80, 80)
    ax[1].set_title("Monthly by fund: 12-month sums per person, % vs a year earlier")
    ax[1].legend(fontsize=8)
    fig.tight_layout()
    path = OUT / "excise.png"
    fig.savefig(path, dpi=100)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
