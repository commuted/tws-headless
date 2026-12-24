"""
jackpot.py: jackpot-neutral lottery demand, per draw (Powerball, Mega Millions).

Big-jackpot game sales are driven by the jackpot, and the jackpot by sales:
a feedback loop that makes a rollover run grow roughly geometrically. To see
anything else (hardship, benefit days, refunds, stimulus) that feedback has
to be divided out first. Done in logs, per game and rule period:

  ln S = period effect + draw-day effect + f(ln J) + d * ln(J_ref) + e

  S      national ticket sales for the draw, real 2024 $ per adult
  J      the jackpot ADVERTISED AT THE START of the draw period (the first
         estimate, before that draw's sales revise it), real: set from the
         rolled pool and a forecast, so the draw's own demand can't move it
  f      a smooth curve (B-spline): near the floor regular players dominate,
         at the top "jackpot fever"; its local slope is the elasticity
  J_ref  median starting jackpot over the previous 365 days (real): players
         judge "big" against what they've lately seen ("jackpot fatigue").
         d < 0 means the same jackpot excites less after bigger ones.
  e      jackpot-neutral demand: the series that's left to explain

Cross-check of the geometric normalization: the jackpot's growth per draw,
g = ln(J[n+1] start / J[n] start), should be explained by sales relative to
the jackpot (S/J) during runs.

Tests on e (draws per game, 2010-01-31 on, when both games sold nationwide):
  benefit timing   days 1-5 of the month (SSI on the 1st, many SNAP issuance
                   dates, older Social Security on the 3rd, first paychecks) vs rest
  tax refunds      weekly profile; the PATH Act held EITC refunds until
                   ~Feb 27 from 2017, so a refund-driven bump should move
                   from early February to March after 2017
  stimulus         two weeks after each Economic Impact Payment vs before
  hardship         monthly mean of e vs the change in unemployment

Source: lottoreport.com (national per-draw sales and advertised annuity
jackpot, compiled from the lotteries' reports; Powerball from 1997, Mega
Millions from 2002). Cached in data/jackpot/.

Run from this directory:  python jackpot.py
"""
import html
import re
import time
from pathlib import Path

import numpy as np
import pandas as pd
import requests

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
DATA = HERE / "data" / "jackpot"
BASE = "https://www.lottoreport.com/"
PAGES = {"Powerball": ["powerballsales", "powerballsales2425", "powerballsales2223", "powerballsales5",
                       "powerballsales4", "powerballsales3", "powerballsales2", "Powerballsales1"],
         "Mega Millions": ["mmsales", "mmsales1", "mmsales2", "mmsales3", "mmsales4", "mmsales5",
                           "mmsales6", "mmsales7"]}
START = "2010-01-31"                                   # cross-selling: both games in all lottery states
# Rule periods (price, odds, draw schedule). Each gets its own level and curve.
PERIODS = {"Powerball": ["2010-01-31", "2012-01-15", "2015-10-07", "2021-08-23"],
           "Mega Millions": ["2010-01-31", "2013-10-22", "2017-10-28", "2025-04-08"]}
EIP = {"EIP1": "2020-04-15", "EIP2": "2020-12-29", "EIP3": "2021-03-17"}


def _items(td):
    out = []
    for p in re.split(r"<BR\s*/?>", td, flags=re.I):
        s = html.unescape(re.sub(r"<[^>]+>", "", p)).strip()
        if s:
            out.append(s)
    return out


def _money(s):
    m = re.findall(r"[\d,]+(?:\.\d+)?", s.replace("$", ""))
    return float(m[0].replace(",", "")) if m else np.nan


def _jackpot(s):
    """'$483 $500' -> (483, 500); '$1.15 $1.22 B' -> (1150, 1220); millions."""
    nums = [float(x.replace(",", "")) for x in re.findall(r"\d[\d,]*(?:\.\d+)?", s)]
    if not nums:
        return np.nan, np.nan
    if re.search(r"\d\s*B|\bB(illion)?\b", s, re.I):      # billions; a cell can mix "$980 $1.02 B"
        nums = [n * 1000 if n < 10 else n for n in nums]
    return nums[0], nums[-1]


def fetch_pages(refresh=False):
    DATA.mkdir(parents=True, exist_ok=True)
    for game, pages in PAGES.items():
        for i, p in enumerate(pages):
            f = DATA / f"{p}.htm"
            # The first page of each game holds the current season: refresh daily.
            stale = not f.exists() or (i == 0 and time.time() - f.stat().st_mtime > 86400)
            if refresh or stale:
                r = requests.get(BASE + f"{p}.htm", headers={"User-Agent": "Mozilla/5.0 (research script)"},
                                 timeout=60)
                if r.status_code == 200:
                    f.write_bytes(r.content)
                time.sleep(0.5)


def parse(game) -> pd.DataFrame:
    rows, bad = [], []
    for p in PAGES[game]:
        f = DATA / f"{p}.htm"
        if not f.exists():
            continue
        t = f.read_text(errors="ignore")
        for tr in re.findall(r"<TR[^>]*>(.*?)</TR>", t, re.S | re.I):
            cols = [_items(c) for c in re.findall(r"<TD[^>]*>(.*?)</TD>", tr, re.S | re.I)]
            groups, cur = [], None
            for c in cols:
                if c and re.match(r"\d\d/\d\d/\d\d", c[0]):
                    cur = [c]
                    groups.append(cur)
                elif cur is not None and c:
                    cur.append(c)
            for g in groups:
                if len(g) < 3:
                    continue
                dates, sales, jack = g[0], g[1], g[-1]
                n = len(dates)
                if len(sales) != n or len(jack) != n:
                    print(f"  {p}: column lengths differ ({n}, {len(sales)}, {len(jack)}); group skipped")
                    continue
                for d, s, j in zip(dates, sales, jack):
                    m = re.search(r"(\d{1,2})/(\d{1,2})/(\d\d)\b", d)
                    if not m:
                        bad.append(d)
                        continue
                    j0, j1 = _jackpot(j)
                    rows.append({"date": pd.Timestamp(2000 + int(m.group(3)) if int(m.group(3)) < 90
                                                      else 1900 + int(m.group(3)), int(m.group(1)), int(m.group(2))),
                                 "sales": _money(s), "j_start": j0, "j_final": j1})
    junk = [b for b in bad if re.search(r"\d", b)]
    if junk:
        print(f"  {game}: {len(junk)} unreadable dates skipped, e.g. {junk[:3]}")
    d = pd.DataFrame(rows).dropna(subset=["sales"])
    d = d[d.sales > 0].drop_duplicates("date", keep="first").sort_values("date").set_index("date")
    # Typos on the source pages (a draw with a few dollars of sales): drop draws below a third
    # of the median of their 10 neighbours. Big-jackpot draws only ever sit ABOVE neighbours.
    nb = d.sales.rolling(11, center=True, min_periods=5).median()
    bad = d.sales < nb / 3
    if bad.any():
        print(f"  {game}: dropped {int(bad.sum())} implausible draws: "
              + ", ".join(f"{t.date()} ${v:,.0f}" for t, v in d.sales[bad].items()))
    d = d[~bad]
    d["game"] = game
    return d


def prepare(d: pd.DataFrame, game: str) -> pd.DataFrame:
    cpi = fetch("CPIAUCSL")
    pop = fetch("CNP16OV")                                  # civilian noninstitutional pop 16+, thousands
    defl = (cpi.loc["2024"].mean() / cpi).resample("D").ffill()
    popd = pop.resample("D").interpolate()
    d = d.copy()
    idx = d.index
    f = defl.reindex(idx, method="ffill").values
    d["S"] = d.sales * f / (popd.reindex(idx, method="ffill").values * 1000)     # real $ per adult
    d["J"] = d.j_start * f                                  # real $ millions
    d["J_ref"] = [d.J[(d.index < t) & (d.index >= t - pd.Timedelta(days=365))].median() for t in idx]
    edges = [pd.Timestamp(x) for x in PERIODS[game]]
    d["period"] = np.searchsorted(edges, idx, side="right")
    d["dow"] = idx.dayofweek
    d["dom"] = idx.day
    return d.loc[START:].dropna(subset=["S", "J", "J_ref"])


def fit(d: pd.DataFrame):
    import statsmodels.formula.api as smf
    d = d.copy()
    d["lnS"], d["lnJ"], d["lnJref"] = np.log(d.S), np.log(d.J), np.log(d.J_ref)
    m = smf.ols("lnS ~ C(period) + C(dow) + C(period):bs(lnJ, df=5) + lnJref", data=d).fit(
        cov_type="HAC", cov_kwds={"maxlags": 6})
    d["e"] = m.resid
    d["fitted"] = m.fittedvalues
    return m, d


def elasticity(m, d, game):
    """Local slope of f at several jackpot sizes, latest rule period."""
    p = d.period.max()
    base = d[d.period == p].iloc[[0]].copy()
    out = []
    for jm in (40, 100, 300, 600, 1000):
        lo, hi = base.copy(), base.copy()
        for x, mult in ((lo, 0.95), (hi, 1.05)):
            x["lnJ"] = np.log(jm * mult)
        sl = (m.predict(hi).iloc[0] - m.predict(lo).iloc[0]) / (np.log(1.05) - np.log(0.95))
        out.append(f"${jm}M {sl:.2f}")
    print(f"  sales elasticity to the jackpot, latest period: " + ", ".join(out))


def tests(d: pd.DataFrame, game: str):
    import statsmodels.formula.api as smf
    print(f"\n--- {game}: what moves jackpot-neutral demand e? (e is in log points; x100 = %) ---")
    d = d.copy()
    d["early"] = (d.dom <= 5).astype(int)
    d["year"] = d.index.year
    m = smf.ols("e ~ early + C(year)", data=d).fit(cov_type="HAC", cov_kwds={"maxlags": 6})
    print(f"  days 1-5 of the month vs rest: {100 * m.params['early']:+.1f}% (t={m.tvalues['early']:+.1f}, n={len(d)})")
    bins = pd.cut(d.dom, [0, 3, 5, 10, 15, 20, 25, 31], labels=["1-3", "4-5", "6-10", "11-15", "16-20", "21-25", "26-31"])
    print("  by day of month:", "  ".join(f"{k} {100 * v:+.1f}%" for k, v in d.groupby(bins, observed=True).e.mean().items()))

    # Refund season, before and after the PATH Act EITC hold (refunds from ~Feb 27, 2017 on).
    d["wk"] = d.index.isocalendar().week.astype(int)
    for lab, sl in (("2011-2016", slice("2011", "2016")), ("2017-2019, 2022-2026", None)):
        x = d.loc[sl] if sl else d[(d.year.between(2017, 2019)) | (d.year >= 2022)]
        dm = x.e - x.groupby("year").e.transform("mean")
        early_feb = dm[x.wk.between(5, 7)].mean()
        mar = dm[x.wk.between(9, 12)].mean()
        print(f"  refund season {lab}: weeks 5-7 (early Feb) {100 * early_feb:+.1f}%, "
              f"weeks 9-12 (March) {100 * mar:+.1f}%")

    for k, t in EIP.items():
        t = pd.Timestamp(t)
        before = d.e[(d.index >= t - pd.Timedelta(days=28)) & (d.index < t)].mean()
        after = d.e[(d.index >= t) & (d.index < t + pd.Timedelta(days=14))].mean()
        print(f"  {k} ({t.date()}): 4 weeks before {100 * before:+.1f}%, 2 weeks after {100 * after:+.1f}%")

    ur = fetch("UNRATE")
    mo = d.e.resample("ME").mean().to_frame("e")
    mo["d_ur"] = ur.resample("ME").last().diff(12).reindex(mo.index)
    mo = mo.dropna()
    ex = mo[~mo.index.year.isin([2020, 2021])]
    print(f"  monthly e vs 12-month change in unemployment: corr {mo.e.corr(mo.d_ur):+.2f} (n={len(mo)}); "
          f"excluding 2020-21 {ex.e.corr(ex.d_ur):+.2f}")
    return mo


def geometric_check(d: pd.DataFrame, game: str):
    """Jackpot growth per draw vs sales relative to the jackpot, within runs."""
    x = d.copy()
    x["g"] = np.log(x.J.shift(-1) / x.J)
    x["s_over_j"] = x.S / x.J
    run = x[(x.g > 0) & (x.g < 1)]
    print(f"  geometric check: jackpot growth per draw vs sales/jackpot, corr {run.g.corr(run.s_over_j):+.2f} "
          f"(n={len(run)} rolling draws)")


def main():
    pd.set_option("display.width", 200)
    fetch_pages()
    OUT.mkdir(exist_ok=True)
    allres, months = [], {}
    for game in PAGES:
        raw = parse(game)
        print(f"\n===== {game}: {len(raw)} draws {raw.index.min().date()} to {raw.index.max().date()}")
        yr = raw.sales.groupby(raw.index.year).sum() / 1e9
        print("  sales $bn/yr:", "  ".join(f"{y} {v:.1f}" for y, v in yr.loc[2010:].items()))
        d = prepare(raw, game)
        m, d = fit(d)
        print(f"  fit: R2 {m.rsquared:.2f} on {int(m.nobs)} draws; fatigue (ln J_ref) {m.params['lnJref']:+.2f} "
              f"(t={m.tvalues['lnJref']:+.1f})")
        elasticity(m, d, game)
        geometric_check(d, game)
        months[game] = tests(d, game)
        allres.append(d)
    res = pd.concat(allres)
    res.to_csv(OUT / "jackpot_draws.csv")
    comb = pd.concat({g: mo.e for g, mo in months.items()}, axis=1).mean(axis=1)
    comb.to_frame("e_mean").to_csv(OUT / "jackpot_demand_monthly.csv")
    chart(res, comb)


def chart(res, comb):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(1, 3, figsize=(19, 5.3))
    a = ax[0]
    for g, x in res.groupby("game"):
        a.scatter(x.J, x.S, s=4, alpha=0.4, label=g)
    a.set_xscale("log")
    a.set_yscale("log")
    a.set_xlabel("starting jackpot, real $M")
    a.set_ylabel("sales per adult, real $")
    a.set_title("Sales vs jackpot (log-log)")
    a.legend(fontsize=8)
    a = ax[1]
    a.plot(comb.index, 100 * comb, lw=1)
    a.plot(comb.index, 100 * comb.rolling(12).mean(), "k", lw=2)
    a.axhline(0, color="grey", lw=0.6)
    a.set_title("Jackpot-neutral demand, monthly mean of residual (%)")
    a = ax[2]
    for g, x in res.groupby("game"):
        a.plot(x.groupby("dom").e.mean().mul(100), "o-", label=g)
    a.axhline(0, color="grey", lw=0.6)
    a.set_xlabel("day of month")
    a.set_title("Jackpot-neutral demand by day of month (%)")
    a.legend(fontsize=8)
    fig.tight_layout()
    path = OUT / "jackpot.png"
    fig.savefig(path, dpi=110)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
