"""Raw sector 61 evidence for the independent Juárez experiment."""

from pathlib import Path
from zipfile import ZipFile

import geopandas as gpd
import pandas as pd

from census_processing.school_locations.inventory import PAIRS

ARCHIVES = {
    "2025_05": Path("2025_05/denue_00_61_shp.zip"),
    "2024_11": Path("2024_11/denue_00_61_1124_shp.zip"),
}
CCT_PATTERN = r"08[A-Z]{3}[0-9]{4}[A-Z]"
ACTIVITY_LEVELS = {
    "61111": "PREESCOLAR",
    "61112": "PRIMARIA",
    "61113": "SECUNDARIA",
    "61114": "SECUNDARIA",
}


def read_sector(directory: Path, edition: str) -> gpd.GeoDataFrame:
    """Select by raw codes inside the national archive, independent of CLEE."""
    path = directory / ARCHIVES[edition]
    with ZipFile(path) as archive:
        (layer,) = [n for n in archive.namelist() if n.lower().endswith(".shp")]
    frame = gpd.read_file(
        f"/vsizip/{path.resolve()}/{layer}", where="cve_ent = '08' AND cve_mun = '037'"
    )
    frame.columns = frame.columns.str.lower()
    frame["edition"] = edition
    return frame


def identifiers(sector: pd.DataFrame) -> pd.DataFrame:
    """Keep every occurrence, even repetitions within one establishment."""
    matches = sector.assign(
        clavecct=sector["nom_estab"].str.upper().str.findall(CCT_PATTERN),
        nivel=sector["codigo_act"].astype("string").str[:5].map(ACTIVITY_LEVELS),
    ).explode("clavecct", ignore_index=True)
    return matches.dropna(subset=["clavecct"])


def unique_exact(sector: pd.DataFrame) -> pd.DataFrame:
    return (
        identifiers(sector)
        .dropna(subset=["nivel"])
        .drop_duplicates(["edition", "clavecct", "nivel"], keep=False)
    )


def exact_problems(
    inventory: pd.DataFrame, sector: pd.DataFrame
) -> dict[str, set[str]]:
    """Distinct exact CCTs by cycle among clustered or missing reports."""
    keys = ["clavecct", "nivel"]
    problems = inventory.loc[inventory["position"].isin(["cluster", "missing"])]
    exact = problems.merge(unique_exact(sector)[keys], on=keys)
    return {
        period: set(exact.loc[exact["periodo"].eq(period), "clavecct"])
        for period in PAIRS
    }
