"""
california_fast.py: a monthly California sales-tax pulse, about 3-4 months
ahead of the quarterly taxable-sales tables used by california.py.

  cash     state General Fund sales & use tax cash. CDTFA "Net Cash Receipts -
           General Fund" (monthly 2011-07 on), extended by the Department of
           Finance bulletin ("Sales & Use", Actual), out mid next month.
  breadth  share of the 58 counties whose 1% local-tax payments are below a
           year ago. CDTFA monthly payments to cities and counties (2010-07 on),
           current month posted around the 22nd, for sales ~2 months earlier.
The State Controller's cash report is faster still, but its site refuses
automated downloads, so it isn't used.

Both are 3-month sums against the same 3 months a year earlier: the raw months
follow a two-advances-then-settlement cycle. Real, per resident. Adjusted for:
  General Fund rate 3.9375%, but 4.1875% for 2013-2016 (Prop 30)
  local 1% paid at 0.75% until the triple flip ended (2016-01)
Not adjusted: 2018 CDTFA system change, 2020 payment deferrals (flagged).

Downloads refresh themselves when older than a day (CDTFA OData; new bulletins
from dof.ca.gov, read with pdftotext). If a download fails, the cached copy is
used and a warning printed. Writes out/california_fast.csv for menagerie.py.

    python california_fast.py                     the pulse
    python california_fast.py --daily-dir DIR     also the trade test (DIR as for opportunities.py)
"""
import argparse, json, re, subprocess, time
from pathlib import Path
import numpy as np
import pandas as pd
import requests
from california import DATA, H, ODATA, ca_pop
from fred import fetch

HERE = Path(__file__).parent; OUT = HERE / "out"; E = pd.offsets.MonthEnd
DOF = HERE / "data" / "dof"
BULLETINS = "https://dof.ca.gov/forecasting/economics/economic-and-revenue-updates/"
CASH, PAY = "Net_Cash_Receipts_General_Fund", "Monthly_Local_Allocation_Cities"
MON = "January February March April May June July August September October November December".split()


def fy_month(y0, name):
    k = MON.index(name) + 1
    return pd.Timestamp(y0 + (k < 7), k, 1) + E(0)


def _fresh(f, days=1):
    return f.exists() and time.time() - f.stat().st_mtime < days * 86400


def _odata(name):
    f = DATA / f"{name}.json"
    if _fresh(f):
        return
    rows = []
    while True:
        r = requests.get(ODATA + name, params={"$top": 50000, "$skip": len(rows)}, headers=H, timeout=120)
        r.raise_for_status()
        v = r.json()["value"]
        rows += v
        if len(v) < 50000:
            break
    old = len(json.loads(f.read_text())) if f.exists() else 0
    if len(rows) < 0.9 * old:                      # never replace a good cache with a truncated answer
        raise ValueError(f"{len(rows)} rows, had {old}")
    f.write_text(json.dumps(rows))


def bulletin_links():
    r = requests.get(BULLETINS, headers=H, timeout=60)
    r.raise_for_status()
    u = {x for x in re.findall(r'href="([^"]+\.pdf)"', r.text) if "bulletin" in x.lower() and "chart" not in x.lower()}
    return sorted(requests.compat.urljoin(BULLETINS, x) for x in u)


def _bulletins():
    DOF.mkdir(parents=True, exist_ok=True)
    mark = DOF / ".checked"
    if _fresh(mark):
        return
    for u in bulletin_links():
        pdf = DOF / u.rsplit("/", 1)[-1]
        txt = pdf.with_suffix(".txt")
        if txt.exists():
            continue
        r = requests.get(u, headers=H, timeout=60)
        r.raise_for_status()
        if r.content[:4] != b"%PDF":
            raise ValueError(f"{pdf.name} is not a PDF")
        pdf.write_bytes(r.content)
        subprocess.run(["pdftotext", "-layout", str(pdf), str(txt)], check=True, timeout=60)
        print("new bulletin:", pdf.name)
    mark.touch()


def download():
    for what, f in ((CASH, lambda: _odata(CASH)), (PAY, lambda: _odata(PAY)), ("DOF bulletins", _bulletins)):
        try:
            f()
        except (requests.RequestException, subprocess.SubprocessError, ValueError, KeyError, OSError) as e:
            print(f"WARNING: {what} not refreshed ({type(e).__name__}: {str(e)[:100]}); using the cached copy")


def bulletin_cash(t):
    """(month, actual sales & use tax $) from one bulletin's comparison table, or None"""
    i = t.find("Comparison of Actual and Forecast")
    if i < 0:
        return None
    h = re.search(r"\b(" + "|".join(MON) + r")\s+(20\d\d)", t[i + 40:i + 700], re.I)
    row = re.search(r"Sales & Use\s+\$?\s*([\d,]+)\s+\$?\s*([\d,]+)", t[i:])
    if not h or not row:
        return None
    if re.search(r"(&|\band|-)\s*$", t[i + 40:i + 40 + h.start()], re.I):
        return None                                # two months combined (e.g. Dec 2023: "OCTOBER & NOVEMBER")
    return pd.Timestamp(int(h[2]), MON.index(h[1].capitalize()) + 1, 1) + E(0), float(row[2].replace(",", "")) * 1e6


def dof():
    got = [bulletin_cash(f.read_text(errors="ignore")) for f in sorted(DOF.glob("*.txt"))]
    return pd.Series(dict(g for g in got if g)).sort_index()


def build():
    c = pd.DataFrame(json.loads((DATA / f"{CASH}.json").read_text()))
    c.index = [fy_month(a, b) for a, b in zip(c.FiscalYearFrom, c.Month)]; c = c.sort_index()
    d = dof(); both = pd.concat([d, c.MonthlyPreliminary, c.MonthlyActual], axis=1, keys=["dof", "pre", "act"]).dropna()
    e = 100 * (both.dof / both.pre - 1)
    print(f"DOF bulletin vs CDTFA preliminary, {len(both)} months: median diff {e.median():+.2f}%, worst {e.abs().max():.2f}%")
    cash = c.MonthlyActual.where(c.MonthlyActual > 0, c.MonthlyPreliminary)
    new = d[d.index > cash.index[-1]]; print("months added from DOF:", {str(k.date())[:7]: round(v / 1e6) for k, v in new.items()})
    cash = pd.concat([cash, new]); full = pd.date_range(cash.index[0], cash.index[-1], freq="ME"); print("missing months:", list(full.difference(cash.index).strftime("%Y-%m")))
    cash = cash.reindex(full)
    rate = pd.Series(np.where((full >= "2013-02") & (full <= "2017-01-31"), 4.1875, 3.9375), full)   # cash trails the rate by about a month
    L = pd.DataFrame(json.loads((DATA / f"{PAY}.json").read_text()))
    m = L.melt(["FiscalYearFrom", "JurisdictionId"], [f"Distributed{x}" for x in MON])
    m["t"] = [fy_month(a, b[11:]) for a, b in zip(m.FiscalYearFrom, m.variable)]; m["co"] = m.JurisdictionId.str[:2]
    loc = m.pivot_table(index="t", columns="co", values="value", aggfunc="sum").sort_index(); loc = loc[loc.sum(axis=1) > 0]
    loc = loc.div(np.where(loc.index < "2016-03", .75, 1.0), axis=0)
    cpi = fetch("CPIAUCSL"); cpi.index += E(0); cpi = cpi / cpi["2024"].mean()
    pop = ca_pop(); pop.index = pop.index.to_timestamp(how="end").normalize()
    allm = pd.date_range("2010-07-31", loc.index[-1], freq="ME"); defl = (cpi.reindex(allm).interpolate().ffill() * pop.reindex(allm.union(pop.index)).interpolate().ffill().reindex(allm))
    yy = lambda s: 100 * np.log(s / s.shift(12))
    r3 = lambda s: s.rolling(3).sum()
    o = pd.DataFrame(index=allm)
    # taxable sales implied by the cash: 12 months of receipts / tax rate, 2024 $ per resident
    o["implied_sales_pc"] = ((cash / rate * 100).reindex(allm) / defl).rolling(12).sum()
    o["cash_yoy"] = yy(r3((cash / rate).reindex(allm) / defl)); o["local_yoy"] = yy(r3(loc.sum(axis=1) / defl))
    y = yy(r3(loc.div(defl.reindex(loc.index), axis=0))); o["local_breadth"] = (100 * (y < 0).sum(axis=1) / y.notna().sum(axis=1)).where(y.notna().sum(axis=1) > 50)
    return o


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--daily-dir", help="Yahoo daily JSON, for the trade test"); a = ap.parse_args()
    download(); o = build(); o.to_csv(OUT / "california_fast.csv")
    print("\nlatest (3-month sums, real per resident, % vs a year ago)\n", o.tail(8).round(1).to_string())
    q = pd.read_csv(OUT / "california_vs_contractions.csv").set_index("q"); q.index = pd.PeriodIndex(q.index, freq="Q").to_timestamp(how="end").normalize()
    print("\nagreement with the official quarterly figure, by months after quarter end (all / excluding 2018, 2020-21)")
    x18 = lambda s: s[~s.index.year.isin([2018, 2020, 2021])]
    for col, tgt in (("cash_yoy", "ca_taxable_yoy"), ("local_yoy", "ca_taxable_yoy"), ("local_breadth", "breadth")):
        r = []
        for k in range(0, 5):
            z = pd.concat([q[tgt], o[col].shift(-k)], axis=1).dropna(); r.append(f"+{k}: {z.corr().iloc[0,1]:.2f}/{x18(z).corr().iloc[0,1]:.2f}")
        print(f"  {col:<14} vs {tgt:<15}", "  ".join(r), f" n={len(z)}")

    if a.daily_dir:
        trades(a, o)


def trades(a, o):
    import opportunities as op
    m = op.signals()
    f = pd.DataFrame({"cash": o.cash_yoy.shift(1, freq="ME"), "breadth": o.local_breadth}).reindex(m.index)   # cash known end of next month; payments same month
    zs = lambda s: ((s - s.rolling(120, min_periods=24).mean()) / s.rolling(120, min_periods=24).std()).clip(-3, 3)
    old = {"CA taxable sales yoy": -1, "CA county breadth": 1}; us = {"US discretionary yoy": -1, "wage bill yoy": -1, "business loans yoy": -1, "Baa spread": 1}
    U = pd.DataFrame({k: s * zs(m[k]) for k, s in us.items()}); Q = pd.DataFrame({k: s * zs(m[k]) for k, s in old.items()})
    F = pd.DataFrame({"c": -zs(f.cash), "b": zs(f.breadth)})
    start = F.dropna().index[0]
    I = {"California, quarterly": Q.mean(axis=1), "California, fast": F.mean(axis=1), "US only": U.mean(axis=1),
         "index, quarterly CA": pd.concat([Q, U], axis=1).mean(axis=1), "index, fast CA": pd.concat([F, U], axis=1).mean(axis=1)}
    I = {k: v[v.index >= start] for k, v in I.items()}; pd.DataFrame(I).to_csv(OUT / "contraction_index_fast.csv")
    me = lambda s: s.resample("ME").last(); j = me(fetch("DEXJPUS"))
    ca = fetch("FEDFUNDS") - fetch("IRSTCI01JPM156N"); ca = ca.dropna(); ca.index += E(0)
    R = pd.DataFrame({k: me(op.yahoo(a.daily_dir, k + "_long")).pct_change() for k in ("GLD", "TLT", "SPY", "QQQ")})
    R["USDJPY"] = j.pct_change() + ca.reindex(j.index).ffill().shift(1) / 1200; R = 100 * R[(R.index > start) & (R.index <= "2026-11-30")]
    want = {"GLD": 1, "TLT": 1, "USDJPY": -1, "SPY": -1, "QQQ": -1}
    P = np.column_stack([np.sign(v.shift(1).reindex(R.index)) for v in I.values()]); T = op.tt(P, R[list(want)].to_numpy()); nul = op.shift_max(P, R[list(want)].to_numpy())
    print(f"\nnext-month trades, same window for every index: {R.index[0].date()}..{R.index[-1].date()} (n={len(R)}); gain = predicted-direction %/mo, index>0 minus index<0")
    print("  5% bar for the best of these 25 tests: |t| >", round(float(np.quantile(nul, .95)), 2))
    for i, (n, v) in enumerate(I.items()):
        x = v.shift(1).reindex(R.index); s = "  ".join(f"{t} {d*(R[t][x>0].mean()-R[t][x<0].mean()):+.2f} (t {d*T[i,k]:+.1f})" for k, (t, d) in enumerate(want.items()))
        print(f"  {n:<22} now {v.dropna().iloc[-1]:+.2f}, >0 {100*(x>0).mean():.0f}% | {s}")
    x = I["index, fast CA"].shift(1).reindex(R.index)
    for lo, hi in (("2012", "2019"), ("2020", "2022"), ("2023", "2026")):
        w = (R.index >= lo) & (R.index <= hi + "-12-31"); g = R.GLD[w]; print(f"  GLD {lo}-{hi}: index>0 {g[x[w]>0].mean():+.2f}%/mo (n={int((x[w]>0).sum())}), index<0 {g[x[w]<0].mean():+.2f} (n={int((x[w]<0).sum())})")


if __name__ == "__main__":
    main()
