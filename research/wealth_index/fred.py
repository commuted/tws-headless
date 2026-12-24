"""Cached FRED downloads (public CSV endpoint, no API key)."""
import io
import time
import urllib.request
from pathlib import Path

import pandas as pd

DATA = Path(__file__).parent / "data"
URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id={}"
MAX_AGE_DAYS = 7


def fetch(series_id: str, refresh: bool = False) -> pd.Series:
    """One FRED series as a float Series indexed by date. Cached for a week."""
    DATA.mkdir(exist_ok=True)
    path = DATA / f"{series_id}.csv"
    stale = not path.exists() or (time.time() - path.stat().st_mtime) > MAX_AGE_DAYS * 86400
    if refresh or stale:
        with urllib.request.urlopen(URL.format(series_id), timeout=30) as r:
            path.write_bytes(r.read())
    df = pd.read_csv(path)
    df.columns = ["date", series_id]
    s = pd.to_numeric(df[series_id], errors="coerce")
    s.index = pd.to_datetime(df["date"])
    return s.dropna()
