"""
delay.py: the DELAY composite, how long adult milestones are being put off.

Across housing, household formation and childbearing, the one signal every
dataset agreed on was delay (family SIZE by income turned out to be mostly
timing). This combines the yearly delay measures built so far.

Domain H, housing and independence (yearly 1982-2025, from per_person.py
and cohort.py outputs):
  own_pp_25_34     owner households / population, 25-34      (lower = delay)
  headship_25_34   households / population, 25-34           (lower = delay)
  own_30_34        homeownership rate, householders 30-34    (lower = delay)

Domain F, family formation (yearly 2006-2024, no 2020, ACS proxy from
first_birth.py):
  afb_all          age of first-time mothers                 (higher = delay)
  afb_low          same, married with income < $50k
                   (income excl. her earnings, per adult)     (higher = delay)
  first_30plus     % of first births to women 30+            (higher = delay)

Every series is oriented so that HIGHER = MORE DELAY and expressed in
standard deviations from its own mean over its span. A domain is the mean
of its components; the composite is the mean of the domains present
(H alone before 2006), so housing does not dominate by having more lines.

Then: does housing burden (housing.py) LEAD delay? Correlations of
year-to-year changes at leads of 0-3 years. Small samples; read as
indicative only.

Run from this directory:  python delay.py   (after housing, per_person,
cohort and first_birth have been run)
"""
from pathlib import Path

import numpy as np
import pandas as pd

from fred import fetch

HERE = Path(__file__).parent
OUT = HERE / "out"


def housing_domain() -> pd.DataFrame:
    pp = pd.read_csv(OUT / "per_person.csv", header=[0, 1], index_col=0)
    rates = pd.read_csv(OUT / "cohort_rates.csv", index_col=0)
    h = pd.DataFrame({
        "own_pp_25_34": pp[("25 to 34", "per person")],
        "headship_25_34": pp[("25 to 34", "headship")],
        "own_30_34": rates["30 to 34"],
    })
    h.index = h.index.astype(int)
    return -h                                   # lower ownership = more delay


def family_domain() -> pd.DataFrame:
    from first_birth import acs_first_births, wmean
    cpi = fetch("CPIAUCSL")
    cpi = cpi.groupby(cpi.index.year).mean()
    d = acs_first_births(cpi)
    f = pd.DataFrame({
        "afb_all": d.groupby("year").apply(wmean, include_groups=False),
        "afb_low": d[(d.married == "married") & (d.inc < 50_000)].groupby("year").apply(
            wmean, include_groups=False),
        "first_30plus": d.groupby("year").apply(
            lambda x: 100 * np.average(x.age >= 30, weights=x.w), include_groups=False),
    })
    return f


def z(df: pd.DataFrame) -> pd.DataFrame:
    return (df - df.mean()) / df.std()


def burden_annual() -> pd.Series:
    from housing import assemble
    h = assemble()
    return np.log(h["burden"]).groupby(h.index.year).mean().rename("ln_burden")


def main():
    pd.set_option("display.width", 180)
    pd.set_option("display.float_format", lambda v: f"{v:6.2f}")
    H, F = housing_domain(), family_domain()
    raw = pd.concat([H, F], axis=1)
    zH, zF = z(H), z(F)
    out = pd.DataFrame({"housing": zH.mean(axis=1), "family": zF.mean(axis=1)})
    out["composite"] = out[["housing", "family"]].mean(axis=1)
    out = out.loc[1982:]

    print("Components (raw; housing ones shown as NEGATIVE rates, so higher = delay):")
    show = [y for y in (1982, 1990, 2000, 2006, 2008, 2012, 2016, 2019, 2022, 2024, 2025) if y in raw.index]
    print(raw.loc[show].to_string())
    print("\nDelay index (std devs, higher = more delay):")
    print(out.loc[show].to_string())

    # Within-domain agreement: do the components move together?
    print("\nAgreement inside each domain (correlation of year-to-year changes):")
    print("housing:\n" + H.diff().corr().round(2).to_string())
    print("family:\n" + F.diff().corr().round(2).to_string())

    b = burden_annual()
    print("\nDoes housing burden LEAD delay? corr(change in ln burden at t, change in index at t+k):")
    for col in ("housing", "family", "composite"):
        s = out[col].dropna()
        cells = []
        for k in range(0, 4):
            pair = pd.concat([b.diff(), s.diff().shift(-k)], axis=1).dropna()
            cells.append(f"lead {k}: {pair.corr().iloc[0, 1]:+.2f} (n={len(pair)})")
        print(f"  {col:9}  " + "   ".join(cells))
    print("  and in levels: corr(ln burden, index) = " +
          ", ".join(f"{c} {pd.concat([b, out[c]], axis=1).dropna().corr().iloc[0, 1]:+.2f}"
                    for c in ("housing", "family", "composite")))

    OUT.mkdir(exist_ok=True)
    out.to_csv(OUT / "delay_index.csv")
    raw.to_csv(OUT / "delay_components.csv")
    chart(out, zH, zF, b)


def chart(out, zH, zF, b):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    rec = fetch("USREC")
    rec = rec.groupby(rec.index.year).mean()
    fig, ax = plt.subplots(1, 3, figsize=(18, 5))
    for a in ax:
        for y, v in rec.loc[1982:2025].items():
            if v > 0:
                a.axvspan(y - 0.5, y + 0.5, color="grey", alpha=0.25 * v + 0.05, lw=0)
    a = ax[0]
    for c in zH.columns:
        a.plot(zH.index, zH[c], lw=1, label=c)
    a.plot(out.index, out["housing"], "k", lw=2.5, label="housing domain")
    a.set_title("Housing and independence (higher = more delay)")
    a.legend(fontsize=7)
    a = ax[1]
    for c in zF.columns:
        a.plot(zF.index, zF[c], marker="o", ms=3, lw=1, label=c)
    a.plot(out.index, out["family"], "k", lw=2.5, label="family domain")
    a.set_title("Family formation (higher = more delay)")
    a.legend(fontsize=7)
    a = ax[2]
    a.plot(out.index, out["composite"], "k", lw=2.5, label="delay composite")
    a.set_ylabel("std devs")
    a2 = a.twinx()
    bb = b.loc[1982:2025]
    a2.plot(bb.index, bb.values, color="tab:red", alpha=0.7, label="ln housing burden")
    h1, l1 = a.get_legend_handles_labels()
    h2, l2 = a2.get_legend_handles_labels()
    a.legend(h1 + h2, l1 + l2, fontsize=8, loc="upper left")
    a.set_title("Delay composite and housing burden")
    fig.tight_layout()
    path = OUT / "delay.png"
    fig.savefig(path, dpi=110)
    print(f"\nchart: {path}")


if __name__ == "__main__":
    main()
