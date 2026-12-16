"""Reproduce the Juárez inventory from the original SEP files."""

import hashlib
import json
import sys
from decimal import Decimal
from pathlib import Path

import pandas as pd

from census_processing.readers import centros_trabajo, formato_911

PAIRS = {"I2425": 2024, "I2526": 2025}
LEVELS = ("PREESCOLAR", "PRIMARIA", "SECUNDARIA")
CLUSTER = (Decimal("-106.485"), Decimal("31.7465"))


def source_digests(directory: Path) -> dict[str, str]:
    """Record the SEP inputs used in the offline analysis."""
    names = [edition.archive for edition in formato_911.EDITIONS]
    names.extend(centros_trabajo.EDITIONS.values())
    digests = {}
    for name in names:
        with (directory / name).open("rb") as stream:
            digests[name] = hashlib.file_digest(stream, "sha256").hexdigest()
    return digests


def check_preservation(before: pd.DataFrame, after: pd.DataFrame) -> None:
    """Require exactly one unchanged row per key, independently of row order."""
    key = formato_911.KEY
    original = before.set_index(key, drop=False).sort_index()
    joined = after[before.columns].set_index(key, drop=False).sort_index()
    if not original.index.is_unique or not joined.index.is_unique:
        msg = "Duplicate report keys in catalogue lookup"
        raise ValueError(msg)
    if not original.index.equals(joined.index):
        msg = "Report keys changed during catalogue lookup"
        raise ValueError(msg)
    nulls = original.isna().groupby(level="periodo").sum()
    if not nulls.equals(joined.isna().groupby(level="periodo").sum()):
        msg = "Report null counts changed during catalogue lookup"
        raise ValueError(msg)
    if not original.equals(joined):
        msg = "Report values changed during catalogue lookup"
        raise ValueError(msg)


def _position(row: pd.Series) -> str:
    if pd.isna(row["cv_cct"]):
        return "missing"
    if pd.isna(row["published_geometry"]):
        return "unusable"
    # Compare the original decimal tokens, never rounded or projected coordinates.
    pair = Decimal(row["longitud"]), Decimal(row["latitud"])
    return "cluster" if pair == CLUSTER else "other"


def read_inventory(directory: Path) -> pd.DataFrame:
    """Read the four SEP files and attach the paired point to each Juárez report."""
    raw = formato_911.read_formato_911(directory)
    reports = raw.loc[
        raw["entidad"].eq("08") & raw["municipio"].eq("037") & raw["nivel"].isin(LEVELS)
    ].copy()
    del raw
    columns = ["catalogue_year", "cv_cct", "longitud", "latitud", "geometry"]
    entries = pd.concat(
        centros_trabajo.read_catalogue(directory / name, year)[columns]
        for year, name in centros_trabajo.EDITIONS.items()
    ).rename(columns={"geometry": "published_geometry"})
    inventory = reports.assign(catalogue_year=reports["periodo"].map(PAIRS)).merge(
        entries,
        how="left",
        left_on=["catalogue_year", "clavecct"],
        right_on=["catalogue_year", "cv_cct"],
        validate="many_to_one",
    )
    check_preservation(reports, inventory)
    inventory["position"] = inventory.apply(_position, axis=1)
    return inventory.sort_values(formato_911.KEY, ignore_index=True)


def _totals(frame: pd.DataFrame) -> dict[str, int]:
    return {
        "reports": len(frame),
        "ccts": int(frame["clavecct"].nunique()),
        "pupils": int(frame["insc_t"].sum()),
        "groups": int(frame["gpos_t"].sum()),
        "classroom_uses": int(frame["aula_u_t"].sum()),
    }


def audit(directory: Path) -> dict[str, object]:
    sources = source_digests(directory)
    inventory = read_inventory(directory)
    cycles = {}
    for period, year in PAIRS.items():
        reports = inventory.loc[inventory["periodo"].eq(period)]
        cycles[period] = {
            "catalogue_year": year,
            "localities": sorted(reports["localidad"].unique().tolist()),
            "outside_0001": int(reports["localidad"].ne("0001").sum()),
            "total": _totals(reports),
            "positions": {
                group: _totals(reports.loc[reports["position"].eq(group)])
                for group in ("cluster", "missing", "unusable", "other")
            },
        }
    return {"sha256": sources, "cycles": cycles}


if __name__ == "__main__":
    json.dump(audit(Path("data/input/sep")), sys.stdout, indent=2)
    sys.stdout.write("\n")
