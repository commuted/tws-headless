"""
gold.py: gold HOARDED against gold USED, a measure of fear ("human weakness")
next to productive use.

Gold demand splits into
  hoarding     bars + official coins + medals/imitation coins (retail),
               ETF holdings change (financial), central-bank purchases (states)
  industrial   technology: electronics, other industrial, dentistry
  jewellery    consumption; adornment, and in India/China partly savings, so
               kept separate rather than forced into either side
  OTC          opaque residual (mostly large investors); kept separate

Everything is in TONNES, a physical quantity, so the measure doesn't move with
the gold price or with the dollar.

Sources (public, no login):
  World Gold Council, Gold Demand Trends: the supply/demand table on each
    edition's web page (gold.org/goldhub/research/gold-demand-trends/...),
    quarterly from Q1 2022. Editions overlap; the newest revision wins.
    (The full 2010+ spreadsheet needs a free gold.org login, not used here.)
  SPDR Gold Shares (GLD) historical archive: tonnes held, DAILY from Nov 2004.
    The daily hoarding line; GLD is the largest gold ETF (~1/4 of global
    ETF gold).

Measures (quarterly unless noted; 4-quarter sums remove seasonality):
  hoard_t, industrial_t, jewellery_t     tonnes per quarter
  weakness ratio                          tonnes hoarded per tonne used in industry
  hoard share of mine output              hoard_t / mine production
  GLD tonnes (daily), 20-day and 1-year change in tonnes

Run from this directory:  python gold.py
"""
import re
import time
import html as htmlmod
from pathlib import Path

import numpy as np
import pandas as pd
import requests

HERE = Path(__file__).parent
OUT = HERE / "out"
DATA = HERE / "data" / "gold"
GDT = DATA / "gdt"
GLD_XLSX = DATA / "gld_archive.xlsx"
GLD_URL = "https://api.spdrgoldshares.com/api/v1/historical-archive?product=gld&exchange=NYSE&lang=en"
WGC_URL = "https://www.gold.org/goldhub/research/gold-demand-trends/gold-demand-trends-{}"
UA = {"User-Agent": "Mozilla/5.0 (research script)"}
FIRST_EDITION_YEAR = 2023           # first edition whose web page carries the table

# WGC row label (lower-case, punctuation collapsed) -> our key. Labels vary by edition.
LABELS = {
    "mine production": "mine", "recycled gold": "recycled",
    "jewellery consumption": "jewellery",
    "technology": "tech", "electronics": "electronics", "other industrial": "other_ind",
    "dentistry": "dentistry",
    "bars": "bars", "physical bar demand": "bars",
    "official coins": "coins", "official coin": "coins",
    "medals imitation coins": "medals", "medals imitation coin": "medals",
    "total bar and coin": "bar_coin", "total bar coin demand": "bar_coin",
    "etfs similar products": "etf", "etfs and similar products": "etf",
    "central banks other inst": "cb", "central bank and other institutions": "cb",
    "otc and other": "otc",
    "gold demand": "gold_demand",
}


def _norm(s: str) -> str:
    return " ".join(re.sub(r"[^a-z ]+", " ", s.lower()).split())


def _editions(today: pd.Timestamp):
    """(slug, approx publish date) for every edition up to today, oldest first."""
    out = []
    for y in range(FIRST_EDITION_YEAR, today.year + 1):
        for slug, pub in ((f"q1-{y}", f"{y}-05-05"), (f"q2-{y}", f"{y}-08-05"),
                          (f"q3-{y}", f"{y}-11-05"), (f"full-year-{y}", f"{y + 1}-02-10")):
            if pd.Timestamp(pub) <= today:
                out.append(slug)
    return out


def _table(page: str):
    m = re.search(r"<table.*?</table>", page, re.S)
    if not m:
        return None
    rows = []
    for tr in re.findall(r"<tr.*?</tr>", m.group(0), re.S):
        cells = [htmlmod.unescape(re.sub(r"<[^>]+>", "", c)).strip()
                 for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S)]
        rows.append(cells)
    return rows if any("Technology" in r[0] for r in rows if r) else None


def _num(s: str):
    s = s.replace(",", "").replace("–", "").replace("−", "-").strip()
    try:
        return float(s)
    except ValueError:
        return np.nan


def wgc_pages(refresh=False):
    """Cache each edition's page; a page without the table isn't kept."""
    GDT.mkdir(parents=True, exist_ok=True)
    pages = []
    for slug in _editions(pd.Timestamp.today()):
        f = GDT / f"{slug}.html"
        if refresh or not f.exists():
            try:
                r = requests.get(WGC_URL.format(slug), headers=UA, timeout=30)
                if r.status_code == 200 and _table(r.text):
                    f.write_text(r.text, encoding="utf-8")
                time.sleep(0.5)
            except requests.RequestException:
                pass
        if f.exists():
            pages.append((slug, f))
    return pages


def wgc() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Quarterly and annual demand tables (tonnes); newer editions overwrite."""
    q, a = {}, {}
    for slug, f in wgc_pages():
        rows = _table(f.read_text(encoding="utf-8"))
        if not rows:
            continue
        # Header and body cells don't line up by position (blank spacer cells
        # differ between them and between editions), but the non-empty cells do.
        head = [h for h in rows[0][1:] if h.strip()]
        cols = []                                   # (position, kind, period)
        for i, h in enumerate(head):
            mq = re.fullmatch(r"Q([1-4])'(\d\d)", h.strip())
            my = re.fullmatch(r"(20\d\d)", h.strip())
            if mq:
                cols.append((i, "q", pd.Period(f"20{mq.group(2)}Q{mq.group(1)}", "Q")))
            elif my:
                cols.append((i, "a", int(my.group(1))))
        for r in rows[1:]:
            if not r or not r[0]:
                continue
            key = LABELS.get(_norm(r[0]))
            if key is None:
                continue
            body = [c for c in r[1:] if c.strip()]
            if len(body) > len(head):                # an extra dash in the change columns
                body = body[:len(head)]
            if len(body) < len(head):
                print(f"  skipped {slug}: '{r[0]}' has {len(body)} cells for {len(head)} columns")
                continue
            for i, kind, per in cols:
                v = _num(body[i])
                if not np.isnan(v):
                    (q if kind == "q" else a).setdefault(per, {})[key] = v
    Q = pd.DataFrame(q).T.sort_index()
    A = pd.DataFrame(a).T.sort_index()
    for d in (Q, A):
        if "medals" not in d and "bar_coin" in d:
            d["medals"] = np.nan
        d["coins_all"] = d[["coins", "medals"]].sum(axis=1, min_count=1)
        d["retail_hoard"] = d["bar_coin"]
        d["hoard"] = d["bar_coin"] + d["etf"] + d["cb"]
        d["industrial"] = d["tech"]
        d["weakness"] = d["hoard"] / d["industrial"]
        d["hoard_share_mine"] = 100 * d["hoard"] / d["mine"]
    return Q, A


def gld(refresh=False) -> pd.Series:
    """GLD tonnes held, daily."""
    DATA.mkdir(parents=True, exist_ok=True)
    stale = not GLD_XLSX.exists() or time.time() - GLD_XLSX.stat().st_mtime > 86400
    if refresh or stale:
        try:
            r = requests.get(GLD_URL, headers=UA, timeout=60)
            if r.status_code == 200 and r.content[:2] == b"PK":
                GLD_XLSX.write_bytes(r.content)
        except requests.RequestException:
            pass
    d = pd.read_excel(GLD_XLSX, sheet_name="US GLD Historical Archive")
    d["Date"] = pd.to_datetime(d["Date"], format="%d-%b-%Y", errors="coerce")
    t = pd.to_numeric(d["Tonnes of Gold"], errors="coerce")
    s = pd.Series(t.values, index=d["Date"]).dropna()
    return s[~s.index.duplicated(keep="last")].sort_index().rename("gld_tonnes")


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:8.1f}")
    OUT.mkdir(exist_ok=True)
    Q, A = wgc()
    cols = ["mine", "bar_coin", "etf", "cb", "hoard", "tech", "jewellery", "otc", "weakness", "hoard_share_mine"]
    print("World gold demand, tonnes per quarter (WGC):")
    print(Q[cols].to_string())
    S = Q[["hoard", "bar_coin", "etf", "cb", "tech", "jewellery", "mine"]].rolling(4).sum().dropna()
    S["weakness"] = S.hoard / S.tech
    S["hoard_share_mine"] = 100 * S.hoard / S.mine
    print("\nRolling 4 quarters (tonnes per year):")
    print(S.to_string())
    print("\nAnnual (WGC full-year tables):")
    print(A[cols].to_string())

    g = gld()
    daily = pd.DataFrame({"gld_tonnes": g})
    daily["chg_20d"] = g.diff(20)
    daily["chg_1y"] = g - g.reindex(g.index - pd.Timedelta(days=364), method="ffill").values
    daily.to_csv(OUT / "gold_daily.csv")
    # GLD's share of the world's ETF flow, as a check that it tracks the global series.
    gq = g.resample("QE").last().diff()
    gq.index = gq.index.to_period("Q")
    both = pd.concat([gq.rename("gld_flow"), Q["etf"]], axis=1).dropna()
    if len(both) > 4:
        print(f"\nGLD quarterly tonnes change vs global ETF demand: corr {both.corr().iloc[0, 1]:+.2f} "
              f"(n={len(both)}), GLD = {100 * both.gld_flow.abs().sum() / both.etf.abs().sum():.0f}% of gross flow")
    pts = [p for p in ("2008-03-14", "2011-08-22", "2012-12-14", "2015-12-31", "2019-06-03", "2020-10-01",
                       "2023-12-29") if pd.Timestamp(p) <= g.index[-1]]
    print("\nGLD tonnes held:", "  ".join(f"{p[:7]} {g.asof(pd.Timestamp(p)):,.0f}" for p in pts),
          f"  {g.index[-1].date()} {g.iloc[-1]:,.0f}  (max {g.max():,.0f} on {g.idxmax().date()})")

    Qo = Q.copy()
    Qo.index = Qo.index.astype(str)
    Qo.to_csv(OUT / "gold_quarterly.csv")
    chart(Q, S, g)


def chart(Q, S, g):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(1, 3, figsize=(19, 5.3))
    t = Q.index.to_timestamp(how="end")
    a = ax[0]
    a.stackplot(t, Q.bar_coin.clip(lower=0), Q.cb.clip(lower=0), Q.etf.clip(lower=0),
                labels=["bars & coins (retail)", "central banks", "ETF inflows"], alpha=0.75)
    a.plot(t, Q.etf.where(Q.etf < 0), "v", color="tab:green", label="ETF outflows (not stacked)")
    a.plot(t, Q.tech, "k-o", lw=2, label="industrial (technology)")
    a.plot(t, Q.jewellery, "--", color="tab:purple", label="jewellery")
    a.axhline(0, color="grey", lw=0.6)
    a.set_title("World gold demand, tonnes per quarter")
    a.legend(fontsize=8)
    a = ax[1]
    a.plot(t, Q.weakness, "o-", label="quarter")
    ts = S.index.to_timestamp(how="end")
    a.plot(ts, S.weakness, "k-", lw=2, label="4-quarter")
    a.set_title("Weakness ratio: tonnes hoarded per tonne used in industry")
    a.legend(fontsize=8)
    a = ax[2]
    a.plot(g.index, g, lw=1)
    a.set_title("GLD gold held, tonnes (daily)")
    fig.tight_layout()
    path = OUT / "gold.png"
    fig.savefig(path, dpi=110)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
