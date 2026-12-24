"""
opportunities.py: does the contraction index (California taxable sales plus
the national absolute lines) or USD/JPY predict anything tradable?

Timing is by when a number could be KNOWN, not the period it describes:
  California quarterly  quarter end + 5 months (2026Q2 was newest on 2026-12-07)
  retail (Census)       usable at the end of the following month
  wage bill, spread     5 days; H.8 credit 12 days; GLD tonnes 2 days
Values are today's revised data, not first releases (a remaining optimism).

A  INDEX: mean of z-scores (trailing 10 years), higher = contraction, with trade
   directions fixed BEFORE looking: long yen, long TLT, long GLD, short SPY,
   short QQQ, short XLY vs XLP.
B  scan: each signal above/below its trailing 5-year median -> long/short next
   month; direction chosen on data to 2016, scored from 2017.
C  USD/JPY and the gld_usd_swap plugin's daytime decision.
"timing t" removes the asset's average return, so drift earns no credit. Family
p-values shift the returns circularly against the positions and keep the max.

Needs Yahoo daily JSON in --daily-dir. Run from this directory with a python
that has pandas and ibapi:  python opportunities.py --daily-dir DIR
"""
import argparse, json, sqlite3, sys, tempfile
from pathlib import Path
import numpy as np
import pandas as pd
from fred import fetch

HERE = Path(__file__).parent; OUT = HERE / "out"; ROOT = HERE.parents[1]
rng = np.random.default_rng(7)
E = pd.offsets.MonthEnd


def yahoo(d, name, col="adjclose"):
    r = json.loads((Path(d) / f"{name}.json").read_text())["chart"]["result"][0]
    ix = pd.to_datetime(r["timestamp"], unit="s", utc=True).tz_convert("America/New_York").tz_localize(None).normalize()
    v = r["indicators"]["adjclose"][0]["adjclose"] if col == "adjclose" else r["indicators"]["quote"][0][col]
    s = pd.Series(v, ix, dtype=float).dropna(); return s[~s.index.duplicated()]


def signals():
    s = {}
    def csv(f, c, lag, q=False):
        d = pd.read_csv(OUT / f)
        d = d.rename(columns={d.columns[0]: "t"}).set_index("t")[c].dropna()
        d.index = (pd.PeriodIndex(d.index, freq="Q").to_timestamp(how="end").normalize() if q else pd.to_datetime(d.index)) + lag
        return d
    q = E(5)
    s["CA taxable sales yoy"] = csv("california_vs_contractions.csv", "ca_taxable_yoy", q, True)
    s["CA county breadth"] = csv("california_vs_contractions.csv", "breadth", q, True)
    s["CA discretionary yoy"] = csv("california_statewide.csv", "discretionary_yoy", q, True)
    s["CA mix"] = csv("california_statewide.csv", "mix", q, True)
    s["CA business yoy"] = csv("california_statewide.csv", "business_yoy", q, True)
    r = pd.read_csv(OUT / "retail_monthly.csv", nrows=1).columns
    for c, n in (("discretionary_yoy", "US discretionary yoy"), ("necessities_yoy", "US necessities yoy"), ("mix", "US retail mix")):
        if c in r: s[n] = csv("retail_monthly.csv", c, E(2))   # dated 1st of month -> end of next month
    s["wage bill yoy"] = csv("contraction_daily.csv", "wage_yoy", pd.Timedelta(days=5))
    h = pd.Timedelta(days=12)
    s["business loans yoy"] = csv("contraction_weekly.csv", "ci_yoy", h)
    s["maintenance credit yoy"] = csv("contraction_weekly.csv", "maint_yoy", h)
    s["credit mix"] = csv("contraction_weekly.csv", "mix", h)
    s["Baa spread"] = fetch("BAA10Y").pipe(lambda x: x.set_axis(x.index + pd.Timedelta(days=5)))
    s["GLD tonnes 1y chg"] = csv("gold_daily.csv", "chg_1y", pd.Timedelta(days=2))
    m = pd.DataFrame({k: v.sort_index().resample("ME").last() for k, v in s.items()}).sort_index()
    for k in m: m[k] = m[k].ffill(limit=3)
    m["CA breadth 1y chg"] = m["CA county breadth"].diff(12)
    m["Baa spread 3m chg"] = m["Baa spread"].diff(3)
    return m


def shift_max(P, R, reps=2000):
    """null distribution of the largest |timing t| when returns are shifted against positions"""
    out = []
    for k in rng.integers(6, len(R) - 6, reps):
        out.append(np.nanmax(np.abs(tt(P, np.roll(R, k, 0)))))
    return np.array(out)


def tt(P, R):
    """timing t for every position column against every return column"""
    T = np.full((P.shape[1], R.shape[1]), np.nan)
    for j in range(R.shape[1]):
        ok = ~np.isnan(P) & ~np.isnan(R[:, [j]])
        r = np.where(ok, R[:, [j]], np.nan); p = np.where(ok, P, np.nan)
        x = (p - np.nanmean(p, 0)) * (r - np.nanmean(r, 0))
        n = ok.sum(0)
        with np.errstate(all="ignore"):
            T[:, j] = np.where(n >= 30, np.nanmean(x, 0) / (np.nanstd(x, 0, ddof=1) / np.sqrt(n)), np.nan)
    return T


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--daily-dir", required=True)
    ap.add_argument("--db", default=str(ROOT / "historical" / "bars.db")); a = ap.parse_args()
    m = signals()
    jpy = fetch("DEXJPUS"); carry = (fetch("FEDFUNDS") - fetch("IRSTCI01JPM156N")).dropna()
    carry.index = carry.index + E(0)
    me = lambda s: s.resample("ME").last()
    R = pd.DataFrame({k: me(yahoo(a.daily_dir, f)).pct_change() for k, f in
                      (("SPY", "SPY_long"), ("QQQ", "QQQ_long"), ("GLD", "GLD_long"), ("TLT", "TLT_long"), ("XLY", "XLY"), ("XLP", "XLP"))})
    R["XLY-XLP"] = R.XLY - R.XLP; R = R.drop(columns=["XLY", "XLP"])
    R["USDJPY"] = me(jpy).pct_change() + carry.reindex(me(jpy).index).ffill().shift(1) / 1200
    R = R[R.index <= pd.Timestamp("2026-11-30")] * 100
    m["USDJPY 3m trend"] = me(jpy).pct_change(3); m["USDJPY 12m trend"] = me(jpy).pct_change(12)
    m["US-JP rate gap 1y chg"] = carry.shift(1).diff(12)
    m = m[m.index >= "1998-01-31"]
    print("=== current readings (as known at", m.index[-1].date(), ") vs trailing 5-year median ===")
    med = m.rolling(60, min_periods=36).median()
    for k in m: print(f"  {k:<24}{m[k].dropna().iloc[-1]:>8.2f}  median {med[k].dropna().iloc[-1]:>7.2f}")

    # A: one index, directions fixed in advance
    z = (m - m.rolling(120, min_periods=36).mean()) / m.rolling(120, min_periods=36).std()
    parts = {"CA taxable sales yoy": -1, "CA county breadth": 1, "US discretionary yoy": -1, "wage bill yoy": -1,
             "business loans yoy": -1, "Baa spread": 1}
    zz = pd.DataFrame({k: s * z[k].clip(-3, 3) for k, s in parts.items()})
    idx = {"full index": zz.mean(axis=1).where(zz.notna().sum(axis=1) >= 4),
           "California only": zz[["CA taxable sales yoy", "CA county breadth"]].mean(axis=1)}
    pd.DataFrame(idx).to_csv(OUT / "contraction_index.csv")
    print("\n=== A. contraction index, next month, directions fixed in advance ===")
    print("    gain = avg % per month in the predicted direction when index > 0, minus when index < 0")
    want = {"USDJPY": -1, "TLT": 1, "GLD": 1, "SPY": -1, "QQQ": -1, "XLY-XLP": -1}
    for nm, ix in idx.items():
        print(f"  {nm}: latest {ix.dropna().iloc[-1]:+.2f}; from {ix.dropna().index[0].date()}")
        x = ix.shift(1).reindex(R.index); P = np.sign(x.to_numpy())[:, None]
        nul = shift_max(P, R[list(want)].to_numpy())
        for t, d in want.items():
            y = R[t].where(x.notna()); hi, lo = y[x > 0], y[x < 0]
            T = d * tt(P, R[[t]].to_numpy())[0, 0]
            g = d * (hi.mean() - lo.mean()); h2 = y.index >= "2017"
            g2 = d * (y[(x > 0) & h2].mean() - y[(x < 0) & h2].mean())
            print(f"    {'long' if d>0 else 'short':>5} {t:<8} n={hi.count():>3}/{lo.count():<3} gain {g:>6.2f}  t {T:>5.2f}  family p {np.mean(nul>=abs(T)):.2f}   since 2017 {g2:>6.2f}")

    # B: scan with holdout
    P = np.sign(m - med).replace(0, np.nan).shift(1).reindex(R.index)
    dis = R.index < "2017"; Pn, Rn = P.to_numpy(), R.to_numpy()
    t1, t2, ta = tt(Pn[dis], Rn[dis]), tt(Pn[~dis], Rn[~dis]), tt(Pn, Rn)
    n1 = shift_max(Pn[dis], Rn[dis]); na = shift_max(Pn, Rn)
    both = ~np.isnan(t1) & ~np.isnan(t2); sg = np.sign(t1)
    print(f"\n=== B. scan: {P.shape[1]} signals x {R.shape[1]} assets, {both.sum()} testable in both periods ===")
    print(f"  same direction in holdout: {100*np.mean((sg*t2)[both]>0):.0f}% (chance 50%); 5% family bar: discovery |t|>{np.quantile(n1,.95):.2f}, whole |t|>{np.quantile(na,.95):.2f}")
    def rowp(j, k):
        pnl = pd.Series(sg[j, k] * Pn[:, k * 0 + j] * Rn[:, k], R.index)
        h = pnl[~dis].dropna()
        print(f"  {P.columns[j]:<24}{'high->long' if sg[j,k]>0 else 'high->short':<12}{R.columns[k]:<8} disc t {abs(t1[j,k]):>5.2f} (p {np.mean(n1>=abs(t1[j,k])):.2f}) | holdout t {sg[j,k]*t2[j,k]:>5.2f}, {h.mean():>5.2f}%/mo, Sharpe {h.mean()/h.std()*12**.5:>5.2f} | whole t {sg[j,k]*ta[j,k]:>5.2f} (p {np.mean(na>=abs(ta[j,k])):.2f})")
    print("  top 10 by discovery:")
    order = np.argsort(-np.where(both, np.abs(t1), -1).ravel())
    for i in order[:10]: rowp(*divmod(int(i), R.shape[1]))
    print("  top 6 on USDJPY by whole sample:")
    c = list(R.columns).index("USDJPY")
    for j in np.argsort(-np.where(both[:, c], np.abs(ta[:, c]), -1))[:6]: rowp(int(j), c)

    # C: the plugin
    sys.path.insert(0, str(ROOT / "plugins/gld_usd_swap/research"))
    import no_hold_days
    from gap_layer import sma_gap
    o, cl = yahoo(a.daily_dir, "GLD", "open"), yahoo(a.daily_dir, "GLD", "close")
    px = {s: yahoo(a.daily_dir, s, "close") for s in ("UUP", "TLT", "RINF")}
    day = (cl / o - 1) * 1e4; night = (o / cl.shift(1) - 1) * 1e4
    sma = lambda s, f=5, g=20: s.rolling(f).mean() / s.rolling(g).mean() - 1
    jv = (sma(jpy) < 0).where(sma(jpy).notna()).reindex(cl.index, method="ffill", limit=4)   # noon ET fix, known by 15:45
    jv = jv.astype(float)
    def line(l, x):
        x = x.dropna(); print(f"    {l:<52} n={len(x):>5} mean {x.mean():>6.1f} bp  t {x.mean()/(x.std()/len(x)**.5):>5.2f}")
    print("\n=== C1. GLD daytime (09:30->close) by yen trend the evening before, 2005 on ===")
    v = jv.shift(1)
    line("dollar falling vs yen", day[v == 1]); line("dollar rising vs yen", day[v == 0])
    print("  regime variants on daily bars: extra bp per session from daytime holds, net of 1.44 bp per day sat out")
    u, t, r, g = (sma(px["UUP"]) < 0), (sma(px["TLT"]) > 0), (sma(px["RINF"]) > 0), (sma(cl, 20, 60) > 0)
    ok = (px["RINF"].rolling(20).mean().reindex(cl.index).notna()) & jv.notna()
    u, t, r = (x.reindex(cl.index).fillna(False).astype(bool) for x in (u, t, r)); j = jv == 1
    base = u & (t | (g & r)); V = {"current": base, "yen replaces UUP": j & (t | (g & r)), "yen must agree too": base & j,
                                   "UUP or yen": (u | j) & (t | (g & r)), "yen alone": j, "never hold": base & False}
    b = None
    for n, h in V.items():
        h = h[ok].shift(1).dropna().astype(bool); d = day.reindex(h.index)
        x = d.where(h, -1.44); tot = (x + night.reindex(h.index)).dropna(); b = x if b is None else b
        df = (x - b).dropna(); s = df.std()
        print(f"    {n:<20} hold {100*h.mean():>4.0f}%  net {x.mean():>5.2f} bp  total Sharpe {tot.mean()/tot.std()*252**.5:>5.2f}  vs current t {df.mean()/(s/len(df)**.5) if s>0 else 0:>5.2f}  diff by era 2012-16 {df[:"2016"].mean():>5.2f}, 2017-21 {df["2017":"2021"].mean():>5.2f}, 2022- {df["2022":].mean():>5.2f}")
    con = sqlite3.connect(f"file:{a.db}?mode=ro", uri=True)
    f = pd.read_sql("select bar_dt_utc t, what_to_show w, close c from bars where symbol='USD.JPY' and bar_size='5 mins'", con)
    f = f.pivot_table(index="t", columns="w", values="c").mean(axis=1)
    f.index = pd.to_datetime(f.index).tz_localize("UTC").tz_convert("America/New_York")
    at = lambda hhmm: f[f.index.strftime("%H:%M") == hhmm].pipe(lambda s: s.set_axis(s.index.tz_localize(None).normalize()))
    pre, prev = at("09:20").reindex(cl.index), at("15:55").reindex(cl.index)      # 09:20 bar ends 09:25
    mv = (pre / prev.shift(1) - 1) * 1e4
    print(f"\n=== C2. overnight USD/JPY move (16:00 -> 09:25), 5-min bars, {mv.dropna().index[0].date()}..{mv.dropna().index[-1].date()} ===")
    D = {"GLD": day, **{s: (yahoo(a.daily_dir, s, "close") / yahoo(a.daily_dir, s, "open") - 1) * 1e4 for s in ("SPY", "QQQ", "TLT")}}
    for s, d in D.items():
        d = d.reindex(cl.index)
        line(f"{s} daytime after yen UP >25 bp (USDJPY down)", d[mv < -25]); line(f"{s} daytime after yen DOWN >25 bp", d[mv > 25])
        y = pd.concat([mv, d], axis=1).dropna(); rr = y.corr("spearman").iloc[0, 1]
        print(f"      rank correlation {rr:+.3f} (t {rr*(len(y)-2)**.5/(1-rr*rr)**.5:.2f})")
    bars = no_hold_days.load_bars(a.db); fx = f.to_dict()
    swap = {t: {**{k: v for k, v in p.items() if k != "UUP"}, **({"UUP": fx[t]} if t in fx else {})} for t, p in bars.items()}
    def run(b):
        with tempfile.TemporaryDirectory() as tmp:
            _, n_, h_ = no_hold_days.classify(b, Path(tmp))
        return n_, h_
    (nh, hd), (_, hy) = run(bars), run(swap)
    fxday = {t.date() for t in fx}; ds = [d for d in sorted(nh + hd) if pd.Timestamp(d) in day.index and d in fxday]
    A, Y = set(hd), set(hy); x = day.reindex(pd.to_datetime(ds)).to_numpy()
    print(f"\n=== C3. plugin's own code on 5-min bars, USD/JPY fed in place of UUP ({len(ds)} sessions, {ds[0]}..{ds[-1]}) ===")
    H = {"current (UUP)": [d in A for d in ds], "yen replaces UUP": [d in Y for d in ds],
         "both agree": [d in A and d in Y for d in ds], "either": [d in A or d in Y for d in ds],
         "never hold": [False] * len(ds), "always hold": [True] * len(ds)}
    nt = night.reindex(pd.to_datetime(ds)).to_numpy(); b0 = None
    for n, h in H.items():
        h = np.array(h); w = np.where(h, x, -1.44); b0 = w if b0 is None else b0; df = w - b0; tot = w + nt; k = len(df) // 2
        print(f"    {n:<18} hold {100*h.mean():>4.0f}%  held days avg {x[h].mean() if h.any() else 0:>6.1f} bp  net {w.mean():>5.2f} bp/session  total Sharpe {tot.mean()/tot.std()*252**.5:>5.2f}  vs current {df.mean():>5.2f} bp (t {df.mean()/(df.std()/len(df)**.5) if df.any() else 0:>5.2f}; halves {df[:k].mean():>5.2f}, {df[k:].mean():>5.2f})")
    nh, hd = pd.to_datetime(nh), pd.to_datetime(hd)
    print("  on the plugin's own replayed days:")
    for l, ds in (("cash day (sold at open)", nh), ("gold day (held)", hd)):
        k = day.index.isin(ds)
        line(f"GLD, {l}, yen up >25", day[k & (mv < -25)]); line(f"GLD, {l}, yen down >25", day[k & (mv > 25)])
    p1 = (night.corr(mv)); print(f"  same-night correlation of GLD gap and USD/JPY move: {p1:+.2f}")


if __name__ == "__main__":
    main()
