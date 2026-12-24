"""
cps_ceb.py: children EVER BORN by family income, women 40-50 (CPS June
Fertility Supplement, every second year 1998-2024, via the Census API).

This is completed family size: children are counted whether or not they
still live at home, so the ACS "own children under 18 at home" undercount
(early mothers' older children have left) does not apply.

Variables differ by wave and are looked up from each wave's own metadata:
  children ever born   PESF1 (1998-2010), PTSF1 (later)
  family income        HUFAMINC (to 2008), HEFAMINC (2010 on); brackets in
                       that year's dollars, labels read from the API
  age at first birth   PTSAYFC where the wave has it
  weight               PWSSWGT
Downloads women 40-50 but ANALYSES WOMEN 40-44: in 1998-2010 the
supplement asked only women up to 44 (45-50 carry the not-in-universe code,
127 in 1998-2002, -1 after), so 40-44 is the one age band valid in every
wave. Counts above 20 are treated as missing; 5+ is capped at 5. Brackets are converted to 2024 dollars (CPI-U) by their bounds.

Key: ~/.config/census_api_key, never printed.
Run from this directory:  python cps_ceb.py
"""
import json
import re
import time
import urllib.request
from pathlib import Path

import numpy as np
import pandas as pd

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
DATA = HERE / "data" / "cps_fert"
WAVES = list(range(1998, 2025, 2))
API = "https://api.census.gov/data/{y}/cps/fertility/jun"


def key() -> str:
    return (Path.home() / ".config" / "census_api_key").read_text().strip()


def get_json(url: str, tries: int = 4):
    for attempt in range(tries):
        try:
            with urllib.request.urlopen(url, timeout=300) as r:
                return json.load(r)
        except Exception as e:                    # never echo the URL (it may hold the key)
            if attempt == tries - 1:
                raise RuntimeError(f"request failed: {type(e).__name__}") from None
            time.sleep(5 * (attempt + 1))


def wave_vars(y: int) -> dict:
    meta = DATA / f"vars_{y}.json"
    if not meta.exists():
        DATA.mkdir(parents=True, exist_ok=True)
        meta.write_text(json.dumps(get_json(API.format(y=y) + "/variables.json")))
    v = json.loads(meta.read_text())["variables"]
    ceb = "PTSF1" if "PTSF1" in v else "PESF1"
    inc = "HEFAMINC" if "HEFAMINC" in v else "HUFAMINC"
    return {"ceb": ceb, "inc": inc, "afb": "PTSAYFC" if "PTSAYFC" in v else None,
            "inc_labels": v[inc].get("values", {}).get("item", {}),
            "ceb_labels": v[ceb].get("values", {}).get("item", {})}


def bracket_bounds(label: str):
    """'40,000 To 49,999' -> (40000, 50000); 'Less Than $5,000' -> (0, 5000);
    '150,000 or More' -> (150000, inf)."""
    nums = [float(n.replace(",", "")) for n in re.findall(r"[\d,]{3,}", label)]
    low = label.lower()
    if "less than" in low or "under" in low:
        return 0.0, nums[0]
    if "more" in low or "over" in low:
        return nums[0], np.inf
    if len(nums) == 2:
        return nums[0], nums[1] + 1
    return np.nan, np.nan


def load_wave(y: int) -> pd.DataFrame:
    path = DATA / f"women40_50_{y}.csv"
    if path.exists():
        return pd.read_csv(path)
    v = wave_vars(y)
    cols = [v["ceb"], v["inc"], "PRTAGE", "PWSSWGT", "PEMARITL"] + ([v["afb"]] if v["afb"] else [])
    rows = get_json(API.format(y=y) + f"?get={','.join(cols)}&PESEX=2&PRTAGE=40:50&key={key()}")
    df = pd.DataFrame(rows[1:], columns=rows[0])
    df = df.rename(columns={v["ceb"]: "ceb", v["inc"]: "inc_code", "PRTAGE": "age",
                            "PWSSWGT": "w", "PEMARITL": "marital"} |
                   ({v["afb"]: "age_first_birth"} if v["afb"] else {}))
    df = df.loc[:, ~df.columns.duplicated()]
    df.insert(0, "year", y)
    df.to_csv(path, index=False)
    return df


def prepare(df: pd.DataFrame, cpi: pd.Series) -> pd.DataFrame:
    y = int(df["year"].iloc[0])
    v = wave_vars(y)
    d = df.copy()
    for c in ("ceb", "inc_code", "age", "w", "marital"):
        d[c] = pd.to_numeric(d[c], errors="coerce")
    d = d[(d["ceb"] >= 0) & (d["ceb"] <= 20) & (d["inc_code"] > 0) & (d["w"] > 0)
          & (d["age"] >= 40) & (d["age"] <= 44)]
    bounds = {int(k): bracket_bounds(lab) for k, lab in v["inc_labels"].items()
              if k.lstrip("-").isdigit() and int(k) > 0}
    f = cpi[2024] / cpi[y]
    d["inc_lo24"] = d["inc_code"].map(lambda c: bounds.get(int(c), (np.nan, np.nan))[0] * f)
    d["inc_hi24"] = d["inc_code"].map(lambda c: bounds.get(int(c), (np.nan, np.nan))[1] * f)
    d["inc_label"] = d["inc_code"].map(lambda c: v["inc_labels"].get(str(int(c)), "?"))
    d["ceb"] = d["ceb"].clip(upper=5)
    return d


# One open top group: the oldest waves' top bracket ("75,000 or more" in
# 1998) starts near $145k in 2024 dollars, so nothing finer is comparable.
GROUPS = [(0, 25_000), (25_000, 50_000), (50_000, 75_000), (75_000, 100_000),
          (100_000, 150_000), (150_000, np.inf)]


def group_of(lo: float, hi: float):
    """Assign a bracket (2024 $) to a fixed group by its midpoint; an
    open top bracket goes by its lower bound."""
    if not np.isfinite(hi):                       # open top bracket
        mid = max(lo, 150_000) if lo >= 135_000 else lo * 1.25
    else:
        mid = (lo + hi) / 2
    for a, b in GROUPS:
        if a <= mid < b:
            return f"{int(a/1000)}k-{int(b/1000)}k" if np.isfinite(b) else f"{int(a/1000)}k+"
    return None


def summarise(d: pd.DataFrame) -> pd.DataFrame:
    d = d.copy()
    d["group"] = [group_of(lo, hi) for lo, hi in zip(d.inc_lo24, d.inc_hi24)]
    rows = []
    for (y, g), x in d.groupby(["year", "group"]):
        w = x.w
        r = {"year": y, "group": g, "women_m": w.sum() / 1e6, "n": len(x),
             "ceb": np.average(x.ceb, weights=w),
             "pct_childless": 100 * np.average(x.ceb == 0, weights=w),
             "pct_3plus": 100 * np.average(x.ceb >= 3, weights=w),
             "ceb_mothers": np.average(x.ceb[x.ceb > 0], weights=w[x.ceb > 0]) if (x.ceb > 0).any() else np.nan}
        if "age_first_birth" in x:
            afb = pd.to_numeric(x["age_first_birth"], errors="coerce")
            ok = (afb > 10) & (afb < 50) & (x.ceb > 0)
            r["age_first_birth"] = np.average(afb[ok], weights=w[ok]) if ok.any() else np.nan
        rows.append(r)
    s = pd.DataFrame(rows)
    order = [f"{int(a/1000)}k-{int(b/1000)}k" if np.isfinite(b) else f"{int(a/1000)}k+" for a, b in GROUPS]
    s["group"] = pd.Categorical(s["group"], order, ordered=True)
    return s.sort_values(["year", "group"])


def main():
    pd.set_option("display.width", 200)
    pd.set_option("display.float_format", lambda v: f"{v:6.2f}")
    cpi = fetch("CPIAUCSL")
    cpi = cpi.groupby(cpi.index.year).mean()
    frames = []
    for y in WAVES:
        try:
            raw = load_wave(y)
        except RuntimeError as e:
            print(f"  {y}: {e}")
            continue
        d = prepare(raw, cpi)
        v = wave_vars(y)
        top = max((bracket_bounds(l) for k, l in v["inc_labels"].items()
                   if k.lstrip("-").isdigit() and int(k) > 0), key=lambda b: b[0])
        print(f"  {y}: {len(d):,} women 40-50, CEB var {v['ceb']}, income {v['inc']} "
              f"({len(v['inc_labels'])} codes, top bracket from ${top[0]:,.0f} = "
              f"${top[0]*cpi[2024]/cpi[y]:,.0f} in 2024 $)", flush=True)
        frames.append(d)
    d = pd.concat(frames, ignore_index=True)
    s = summarise(d)
    OUT.mkdir(exist_ok=True)
    s.to_csv(OUT / "cps_ceb_by_income.csv", index=False)

    print("\nChildren ever born, women 40-44, by family income (2024 $):")
    for col in ("ceb", "pct_3plus", "pct_childless", "ceb_mothers", "age_first_birth"):
        if col not in s:
            continue
        w = s.pivot(index="year", columns="group", values=col)
        if w.notna().sum().sum() == 0:
            continue
        print(f"\n{col}:")
        print(w.to_string())


if __name__ == "__main__":
    main()
