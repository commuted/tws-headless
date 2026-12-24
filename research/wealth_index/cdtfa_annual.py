"""
cdtfa_annual.py: annual California series from the CDTFA open data API.

  insurance   Insurance_Tax_Assessed_by_Insurer_Type: the gross premiums tax
              is 2.35% of premiums, so tax / 0.0235 = premiums written in
              California, by insurer type and business year (1998-).
              Real 2024 $ per resident: fire and casualty (home, auto,
              business: the cost of protecting what you own), title (moves
              with home sales and refinancing), life.
  alcohol     Alcohol_Consumption_Per_Capita: gallons per resident by fiscal
              year (1936-, gaps before ~1961): beer, wine, spirits, and pure
              alcohol (beer 4.5%, wine 12%, spirits 40%).

The API is the portal's documented OData service (no login). Each pull is
checked: the columns used must exist and the latest year must not go
backwards, so a change at CDTFA fails loudly instead of silently.

Run from this directory:  python cdtfa_annual.py
"""
import time
from pathlib import Path

import pandas as pd
import requests

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"
DATA = HERE / "data" / "cdtfa"
ODATA = "https://cdtfa.ca.gov/dataportal/api/odata/"
H = {"User-Agent": "Mozilla/5.0 (research script)"}
PREMIUM_TAX_RATE = 0.0235
NEED = {
    "Insurance_Tax_Assessed_by_Insurer_Type": {"BusinessYear", "TypeOfInsurer", "AssessedAmount"},
    "Alcohol_Consumption_Per_Capita": {"FiscalYearTo", "PerCapitaBeerConsumptionGallons",
                                       "PerCapitaWineConsumptionGallons",
                                       "PerCapitaDistilledSpiritsConsumptionGallons"},
}


def pull(name: str, year_col: str, max_age_days=7) -> pd.DataFrame:
    """Fetch an OData dataset (cached), check its schema and that it hasn't shrunk."""
    DATA.mkdir(parents=True, exist_ok=True)
    f = DATA / f"{name}.csv"
    old = pd.read_csv(f) if f.exists() else None
    if old is None or time.time() - f.stat().st_mtime > max_age_days * 86400:
        try:
            r = requests.get(ODATA + name, params={"$top": 100000}, headers=H, timeout=120)
            r.raise_for_status()
            new = pd.DataFrame(r.json()["value"])
        except (requests.RequestException, ValueError, KeyError) as e:
            if old is None:
                raise RuntimeError(f"CDTFA {name}: download failed ({type(e).__name__}), no cache") from None
            print(f"  CDTFA {name}: download failed ({type(e).__name__}); using cache from "
                  f"{time.strftime('%Y-%m-%d', time.localtime(f.stat().st_mtime))}")
            new = None
        if new is not None:
            if name.startswith("Insurance") and "BusinessYear" not in new and "AssessmentYear" in new:
                # Dec 2026: BusinessYear was dropped and AssessmentYear now holds what it held
                # (checked against the old file). Re-checked here, so a year shift can't slip in.
                new["BusinessYear"] = new.AssessmentYear
                if old is not None:
                    k = ["BusinessYear", "TypeOfInsurer"]
                    m = old.merge(new, on=k, suffixes=("_old", "_new"))
                    same = (m.AssessedAmount_old == m.AssessedAmount_new).mean() if len(m) else 0
                    if same < 0.9:
                        raise RuntimeError(f"CDTFA {name}: only {same:.0%} of known years match; year column shifted?")
            missing = NEED[name] - set(new.columns)
            if missing:
                raise RuntimeError(f"CDTFA {name}: columns changed, missing {sorted(missing)}")
            if old is not None and new[year_col].max() < old[year_col].max():
                raise RuntimeError(f"CDTFA {name}: latest year went backwards "
                                   f"({old[year_col].max()} -> {new[year_col].max()})")
            new.to_csv(f, index=False)
    return pd.read_csv(f)


def real_per_resident(nominal: pd.Series) -> pd.Series:
    cpi = fetch("CPIAUCSL")
    cpi = cpi.groupby(cpi.index.year).mean()
    pop = fetch("CAPOP")
    pop = pd.Series(pop.values * 1000, index=pop.index.year)
    pop = pop.reindex(nominal.index).ffill()               # carry the last population estimate
    return nominal * (cpi.loc[2024] / cpi).reindex(nominal.index) / pop


def insurance() -> pd.DataFrame:
    d = pull("Insurance_Tax_Assessed_by_Insurer_Type", "BusinessYear")
    # Dec 2026 relabelling: 1998-2024 amounts are identical to the old "Fire and Casualty";
    # 2025 alone reads "Property, Casualty & Home" (no other category vanished, +7.9% on 2024).
    d["TypeOfInsurer"] = d.TypeOfInsurer.replace({"Property & Casualty": "Fire and Casualty",
                                                  "Property, Casualty & Home": "Fire and Casualty"})
    t = d[d.TypeOfInsurer.isin(["Fire and Casualty", "Life", "Title"])].pivot_table(
        index="BusinessYear", columns="TypeOfInsurer", values="AssessedAmount", aggfunc="sum")
    if t.shape[1] != 3 or t.iloc[-1].isna().any():
        raise RuntimeError(f"CDTFA insurance: category missing in {t.index[-1]}, have {list(t.iloc[-1].dropna().index)}")
    out = pd.DataFrame({c.lower().replace(" and ", "_").replace(" ", "_"): real_per_resident(t[c] / PREMIUM_TAX_RATE)
                        for c in t.columns})
    out.index.name = "year"
    return out


def alcohol() -> pd.DataFrame:
    d = pull("Alcohol_Consumption_Per_Capita", "FiscalYearTo")
    a = d.drop_duplicates("FiscalYearTo").set_index("FiscalYearTo").sort_index()
    out = pd.DataFrame({"beer": a.PerCapitaBeerConsumptionGallons, "wine": a.PerCapitaWineConsumptionGallons,
                        "spirits": a.PerCapitaDistilledSpiritsConsumptionGallons})
    out["ethanol"] = out.beer * 0.045 + out.wine * 0.12 + out.spirits * 0.40
    out.index.name = "fiscal_year"
    return out


def main():
    pd.set_option("display.float_format", lambda v: f"{v:9.2f}")
    OUT.mkdir(exist_ok=True)
    ins = insurance()
    ins.to_csv(OUT / "ca_insurance_annual.csv")
    print("Implied premiums written in California, real 2024 $ per resident:")
    print(ins.tail(8).to_string())
    alc = alcohol()
    alc.to_csv(OUT / "ca_alcohol_annual.csv")
    print("\nAlcohol, gallons per resident (fiscal years):")
    print(alc.tail(8).to_string())


if __name__ == "__main__":
    main()
