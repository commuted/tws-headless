"""
health.py: is every data source behind the menagerie still alive, still
shaped the way the scripts expect, and current?

One line per source:
  OK      reachable, columns as expected, newest data within the normal lag
  LATE    newest data older than the normal lag (up to twice it)
  STALE   much older than the normal lag: a source stopped, or a script's
          cache isn't refreshing
  FAIL    unreachable, or the shape changed (missing columns, nothing parsed)

Three kinds of source:
  live      official APIs (FRED, Treasury, Census, CDTFA) and the web pages
            read as data (World Gold Council, GLD archive, LottoReport):
            probed now
  manual    files downloaded by hand (Fed DFA, FHFA NMDB, Census HVS, BLS):
            checked for how current their newest period is, with where to
            refresh them
  outputs   every menagerie row: its "as of" date against its frequency

"Normal lag" = days from the END of the newest period to today that the
source usually needs to publish the next one.

Exit code 1 if anything is FAIL or STALE.

Run from this directory:  python health.py          (about a minute)
"""
import io
import re
import sys
import time
from pathlib import Path

import pandas as pd
import requests

HERE = Path(__file__).parent
OUT = HERE / "out"
DATA = HERE / "data"
H = {"User-Agent": "Mozilla/5.0 (research script)"}
TODAY = pd.Timestamp.today().normalize()
TRE = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/"
CDTFA = "https://cdtfa.ca.gov/dataportal/api/odata/"
LAG = {"daily": 7, "weekly": 21, "monthly": 60, "quarterly": 200, "annual": 600}


class Shape(Exception):
    """The source answered but not in the expected shape."""


def _get(url, params=None, timeout=60):
    try:
        r = requests.get(url, params=params, headers=H, timeout=timeout)
    except requests.RequestException as e:
        raise ConnectionError(type(e).__name__) from None   # never echo the URL (it can carry a key)
    if r.status_code != 200:
        raise ConnectionError(f"HTTP {r.status_code}")
    return r


def period_end(t: pd.Timestamp, freq: str) -> pd.Timestamp:
    if freq == "monthly":
        return t + pd.offsets.MonthEnd(0)
    if freq == "quarterly":
        return t.to_period("Q").end_time.normalize()
    if freq == "annual":
        return pd.Timestamp(f"{t.year}-12-31")
    return t


# ---------- live probes: each returns (newest date, note) ----------

def fred(series, freq):
    def f():
        r = _get("https://fred.stlouisfed.org/graph/fredgraph.csv", {"id": series})
        d = pd.read_csv(io.StringIO(r.text))
        if d.shape[1] != 2:
            raise Shape(f"{d.shape[1]} columns")
        v = pd.to_numeric(d.iloc[:, 1], errors="coerce")
        t = pd.to_datetime(d.iloc[:, 0])[v.notna()]
        (DATA / f"{series}.csv").write_text(r.text)           # refresh the cache fred.py reads
        return period_end(t.max(), freq), f"{v.notna().sum()} obs"
    return f


def treasury(table, field, value, amt):
    def f():
        r = _get(TRE + table, {"filter": f"{field}:eq:{value}", "fields": f"record_date,{amt}",
                               "sort": "-record_date", "page[size]": 1})
        d = r.json()["data"]
        if not d or amt not in d[0]:
            raise Shape("no rows or field renamed")
        return pd.Timestamp(d[0]["record_date"]), f"'{value}'"
    return f


def mts():
    r = _get(TRE + "mts/mts_table_4", {"filter": "classification_desc:eq:Highway Trust Fund",
                                        "fields": "record_date,current_month_net_rcpt_amt",
                                        "sort": "-record_date", "page[size]": 1})
    d = r.json()["data"]
    if not d:
        raise Shape("Highway Trust Fund row missing")
    return pd.Timestamp(d[0]["record_date"]), "excise by trust fund"


def census_lottery():
    key = (Path.home() / ".config" / "census_api_key").read_text().strip()
    y = TODAY.year
    for yr in range(y - 1, y - 5, -1):
        r = requests.get("https://api.census.gov/data/timeseries/govsstatefin",
                         params={"get": "AGG_DESC,AMOUNT,ITEM_CODE", "for": "us:*", "time": str(yr),
                                 "ITEM_CODE": "Z51", "key": key}, headers=H, timeout=60)
        if r.status_code == 200 and r.text.strip():
            return pd.Timestamp(f"{yr}-12-31"), f"lottery sales, FY{yr}"
        if r.status_code not in (200, 204):
            raise ConnectionError(f"HTTP {r.status_code}")
    raise Shape("no year with item Z51 in the last 4")


def cdtfa(name, need, order, latest):
    def f():
        r = _get(CDTFA + name, {"$top": 1, "$orderby": order})
        v = r.json().get("value")
        if not v:
            raise Shape("empty")
        missing = set(need) - set(v[0])
        if missing:
            raise Shape(f"missing columns {sorted(missing)}")
        return latest(v[0]), ""
    return f


def ca_cash():
    import california_fast as cf
    v = _get(CDTFA + cf.CASH, {"$top": 24, "$orderby": "FiscalYearFrom desc"}).json().get("value")
    if not v or not {"FiscalYearFrom", "Month", "MonthlyActual", "MonthlyPreliminary"} <= set(v[0]):
        raise Shape("empty or columns renamed")
    return max(cf.fy_month(r["FiscalYearFrom"], r["Month"]) for r in v if r["MonthlyPreliminary"] or r["MonthlyActual"]), ""


def ca_payments():
    import california_fast as cf
    v = _get(CDTFA + cf.PAY, {"$top": 700, "$orderby": "FiscalYearFrom desc"}).json().get("value")
    if not v or not {"FiscalYearFrom", "JurisdictionId", "DistributedJuly"} <= set(v[0]):
        raise Shape("empty or columns renamed")
    t = max(cf.fy_month(r["FiscalYearFrom"], m) for r in v for m in cf.MON if r.get(f"Distributed{m}"))
    return min(t, TODAY), "payment month"                    # the current month posts around the 22nd


def ca_bulletin():
    import california_fast as cf
    cf.download()
    n, s = len(list(cf.DOF.glob("*.txt"))), cf.dof()
    if s.empty or not cf.bulletin_links():
        raise Shape("no bulletin links, or no Sales & Use row parsed")
    return s.index.max(), f"{len(s)} of {n} bulletins parsed"


def wgc():
    import gold
    slugs = gold._editions(TODAY)
    for slug in reversed(slugs[-2:]):                         # newest expected edition, else the one before
        r = requests.get(gold.WGC_URL.format(slug), headers=H, timeout=60)
        rows = gold._table(r.text) if r.status_code == 200 else None
        if rows:
            qs = re.findall(r"Q([1-4])'(\d\d)", " ".join(rows[0]))
            ys = re.findall(r"\b(20\d\d)\b", " ".join(rows[0]))
            if qs:
                q, yy = max((int("20" + y), int(q)) for q, y in qs)[::-1]
                return pd.Period(f"{yy}Q{q}", "Q").end_time.normalize(), slug
            if ys:
                return pd.Timestamp(f"{max(ys)}-12-31"), slug
        if r.status_code != 200 and slug == slugs[-1]:
            continue
    raise Shape("no demand table on the latest edition pages")


def gld():
    import gold
    r = _get(gold.GLD_URL, timeout=90)
    if r.content[:2] != b"PK":
        raise Shape("not an xlsx (endpoint moved?)")
    d = pd.read_excel(io.BytesIO(r.content), sheet_name="US GLD Historical Archive")
    if "Tonnes of Gold" not in d:
        raise Shape("'Tonnes of Gold' column missing")
    t = pd.to_datetime(d["Date"], format="%d-%b-%Y", errors="coerce")
    ok = pd.to_numeric(d["Tonnes of Gold"], errors="coerce").notna()
    gold.GLD_XLSX.write_bytes(r.content)
    return t[ok].max(), f"{ok.sum()} days"


def lottoreport(game):
    def f():
        import contextlib
        import jackpot
        with contextlib.redirect_stdout(io.StringIO()) as buf:   # the parser reports source typos; count them
            jackpot.fetch_pages()
            d = jackpot.parse(game)
        skipped = sum(int(n) for n in re.findall(r"(\d+) (?:unreadable|implausible)", buf.getvalue()))
        if d.empty:
            raise Shape("nothing parsed")
        return d.index.max(), f"{len(d)} draws" + (f", {skipped} source typos skipped" if skipped else "")
    return f


# ---------- manual files ----------

def manual_dfa():
    d = pd.read_csv(DATA / "dfa" / "dfa-networth-levels-detail.csv", usecols=["Date"])
    q = pd.Period(d.Date.str.replace(":", "").max(), "Q")
    return q.end_time.normalize(), "federalreserve.gov/releases/z1/dataviz/dfa (download all)"


def manual_fhfa():
    d = pd.read_csv(DATA / "fhfa" / "nmdb_new_national_quarterly.csv", usecols=["YEAR", "QUARTER"])
    y = d.YEAR.max()
    q = d[d.YEAR == y].QUARTER.astype(str).str.extract(r"(\d)")[0].astype(int).max()
    return pd.Period(f"{y}Q{q}", "Q").end_time.normalize(), "fhfa.gov NMDB new-mortgage statistics zip"


def manual_bls():
    d = pd.read_csv(DATA / "bls" / "population_by_age.csv", index_col=0)
    return pd.Timestamp(f"{int(d.index.max())}-12-31"), "BLS API v1, LNU00000089/91/93"


CHECKS = [
    # (kind, source, frequency, function)
    ("live", "FRED CPI (CPIAUCSL)", "monthly", fred("CPIAUCSL", "monthly")),
    ("live", "FRED population (POPTHM)", "monthly", fred("POPTHM", "monthly")),
    ("live", "FRED C&I loans (TOTCI)", "weekly", fred("TOTCI", "weekly")),
    ("live", "FRED card loans (CCLACBW027SBOG)", "weekly", fred("CCLACBW027SBOG", "weekly")),
    ("live", "FRED Baa spread (BAA10Y)", "daily", fred("BAA10Y", "daily")),
    ("live", "FRED retail sales (RSAFS)", "monthly", fred("RSAFS", "monthly")),
    ("live", "FRED housing starts (HOUST)", "monthly", fred("HOUST", "monthly")),
    ("live", "FRED Z.1 capex (BOGZ1FA105050005Q)", "quarterly", fred("BOGZ1FA105050005Q", "quarterly")),
    ("live", "FRED CA coincident (CAPHCI)", "monthly", fred("CAPHCI", "monthly")),
    ("live", "FRED CA population (CAPOP)", "annual", fred("CAPOP", "annual")),
    ("live", "Treasury DTS withheld taxes", "daily",
     treasury("dts/deposits_withdrawals_operating_cash", "transaction_catg", "Taxes - Withheld Individual/FICA",
              "transaction_today_amt")),
    ("live", "Treasury DTS excise", "daily",
     treasury("dts/deposits_withdrawals_operating_cash", "transaction_catg", "Taxes - Miscellaneous Excise",
              "transaction_today_amt")),
    ("live", "Treasury MTS excise by fund", "monthly", mts),
    ("live", "Census state finances (lottery)", "annual", census_lottery),
    ("live", "CDTFA taxable sales, statewide", "quarterly",
     cdtfa("Taxable_Sales_by_Type_of_Business", ["CalendarYear", "Quarter", "BusinessGroupCode",
                                                 "TaxableTransactionsAmount"],
           "CalendarYear desc,QuarterMonthTo desc",
           lambda r: pd.Period(f"{r['CalendarYear']}{r['Quarter']}", "Q").end_time.normalize())),
    ("live", "CDTFA taxable sales, cities", "quarterly",
     cdtfa("Taxable_Sales_Cities", ["CalendarYear", "Quarter", "City", "BusinessGroupCode",
                                    "TaxableTransactionsAmount"], "CalendarYear desc,QuarterMonthto desc",
           lambda r: pd.Period(f"{r['CalendarYear']}{r['Quarter']}", "Q").end_time.normalize())),
    ("live", "CDTFA taxable sales, counties", "quarterly",
     cdtfa("Taxable_Sales_Percent_Change_County", ["CalendarYear", "Quarter", "CountyCode",
                                                   "TotalTaxableTransactions"], "CalendarYear desc,QuarterMonthTo desc",
           lambda r: pd.Period(f"{r['CalendarYear']}{r['Quarter']}", "Q").end_time.normalize())),
    ("live", "CDTFA insurance tax", "annual",
     cdtfa("Insurance_Tax_Assessed_by_Insurer_Type", ["AssessmentYear", "TypeOfInsurer", "AssessedAmount"],
           "AssessmentYear desc", lambda r: pd.Timestamp(f"{r['AssessmentYear']}-12-31"))),   # was BusinessYear
    ("live", "CDTFA alcohol per capita", "annual",
     cdtfa("Alcohol_Consumption_Per_Capita", ["FiscalYearTo", "PerCapitaDistilledSpiritsConsumptionGallons"],
           "FiscalYearTo desc", lambda r: pd.Timestamp(f"{r['FiscalYearTo']}-06-30"))),
    ("live", "CDTFA sales tax cash, monthly", "monthly", ca_cash),
    ("live", "CDTFA local payments, monthly", "monthly", ca_payments),
    ("web", "CA Finance Bulletin", "monthly", ca_bulletin),
    ("web", "World Gold Council demand table", "quarterly", wgc),
    ("web", "GLD holdings archive", "daily", gld),
    ("web", "LottoReport Powerball", "daily", lottoreport("Powerball")),
    ("web", "LottoReport Mega Millions", "daily", lottoreport("Mega Millions")),
    ("manual", "Fed DFA detail files", "quarterly", manual_dfa),
    ("manual", "FHFA NMDB national", "annual", manual_fhfa),
    ("manual", "BLS population by age", "annual", manual_bls),
]
# Per-source normal lag where it differs from the frequency default.
# The bulletin skips January and May, so its newest month can be ~80 days old.
SPECIAL_LAG = {"CDTFA sales tax cash, monthly": 75, "CDTFA local payments, monthly": 55, "CA Finance Bulletin": 85,
               "CDTFA taxable sales, statewide": 200, "CDTFA taxable sales, cities": 200,
               "CDTFA taxable sales, counties": 200, "CDTFA insurance tax": 730, "CDTFA alcohol per capita": 400,
               "Census state finances (lottery)": 730, "FHFA NMDB national": 450, "FRED CA population (CAPOP)": 700,
               "Treasury DTS withheld taxes": 5, "Treasury DTS excise": 5, "LottoReport Powerball": 5,
               "LottoReport Mega Millions": 6, "GLD holdings archive": 5, "Fed DFA detail files": 200,
               "FRED Z.1 capex (BOGZ1FA105050005Q)": 200, "World Gold Council demand table": 130}


def status(age, lag):
    if age <= lag:
        return "OK"
    return "LATE" if age <= 2 * lag else "STALE"


def outputs():
    """Menagerie rows whose newest value is older than their frequency allows."""
    m = pd.read_csv(OUT / "menagerie.csv")
    rows = []
    for _, r in m.iterrows():
        freq = r["freq"]
        t = pd.Timestamp(r["as of"])
        age = (TODAY - period_end(t, freq)).days
        lag = LAG.get(freq, 600) * (2 if freq == "annual" else 1)
        st = status(age, lag)
        if st != "OK":
            rows.append((st, r["measure"], str(t.date()), age))
    return rows, len(m)


def main():
    results = []
    for kind, name, freq, fn in CHECKS:
        t0 = time.time()
        try:
            latest, note = fn()
            age = (TODAY - latest).days
            st = status(age, SPECIAL_LAG.get(name, LAG[freq]))
            results.append((st, kind, name, str(latest.date()), age, note))
        except Shape as e:
            results.append(("FAIL", kind, name, "-", None, f"shape changed: {e}"))
        except (ConnectionError, OSError) as e:
            results.append(("FAIL", kind, name, "-", None, f"unreachable: {e}"))
        except Exception as e:                                # anything else is a failure to read
            results.append(("FAIL", kind, name, "-", None, f"{type(e).__name__}: {str(e)[:80]}"))
        dt = time.time() - t0
        if dt > 30:
            results[-1] = results[-1][:5] + (results[-1][5] + f" (slow: {dt:.0f}s)",)

    w = max(len(r[2]) for r in results)
    print(f"Data source health, {TODAY.date()}\n")
    print(f"{'status':6}  {'kind':6}  {'source':{w}}  {'newest':10}  {'age':>5}  note")
    for st, kind, name, latest, age, note in results:
        print(f"{st:6}  {kind:6}  {name:{w}}  {latest:10}  {'' if age is None else age:>5}  {note}")

    stale_rows, n = outputs()
    print(f"\nMenagerie: {n - len(stale_rows)} of {n} rows current", end="")
    if stale_rows:
        print("; behind:")
        for st, name, asof, age in stale_rows:
            print(f"  {st:6} {name} (as of {asof}, {age} days)")
    else:
        print()
    bad = [r for r in results if r[0] in ("FAIL", "STALE")] + [r for r in stale_rows if r[0] == "STALE"]
    print(f"\n{sum(r[0] == 'OK' for r in results)} OK, {sum(r[0] == 'LATE' for r in results)} late, "
          f"{sum(r[0] == 'STALE' for r in results)} stale, {sum(r[0] == 'FAIL' for r in results)} failed")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
