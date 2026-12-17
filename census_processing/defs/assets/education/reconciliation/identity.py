"""Link reports to actual SEP and IMIP rows, independently of their premises."""

import re
from itertools import combinations

import geopandas as gpd
import pandas as pd

from census_processing.defs.assets.education.reconciliation.normalization import (
    EQUIVALENT,
    INCOMPLETE,
    compare_names,
    normalized,
)
from census_processing.readers.formato_911 import KEY
from census_processing.readers.imip import SHIFTS

CATALOGUE_YEAR = {"I2425": "2024", "I2526": "2025"}
CATALOGUE_SHIFTS = ["c_turno_1", "c_turno_2", "c_turno_3"]


def _observations(
    catalogue: gpd.GeoDataFrame, imip: gpd.GeoDataFrame
) -> gpd.GeoDataFrame:
    """Standardize source identifiers, retaining the original address columns."""
    shifts = catalogue.reindex(columns=CATALOGUE_SHIFTS)
    sep = catalogue.assign(
        source="sep",
        edition=catalogue["catalogue_year"].astype(str),
        source_id=catalogue["cv_cct"],
        clavecct=catalogue["cv_cct"],
        source_name=catalogue["c_nombre"],
        source_level=catalogue["tiponivelsub_c_servicion2"],
        source_shift=[
            "|".join(v for v in row if isinstance(v, str) and v.strip())
            for row in shifts.itertuples(index=False, name=None)
        ],
    )
    municipal = imip.rename(
        columns={"nivel": "source_level", "turno": "source_shift"}
    ).assign(
        source="imip",
        source_id=imip["layer"] + "/" + imip["source_record"].astype(str),
        clavecct=imip["clave"],
        source_name=imip["nombre"],
    )
    observations = gpd.GeoDataFrame(
        pd.concat([sep, municipal], ignore_index=True), geometry="geometry"
    )
    observations["candidate_id"] = (
        observations["source"]
        + "/"
        + observations["edition"]
        + "/"
        + observations["source_id"]
    )
    return observations


def _shift(report: object, source: object) -> str:
    # Catalogue columns may include a numeric prefix such as '1 - MATUTINO'.
    shifts = {
        re.sub(r"^\d+ ", "", normalized(value)) for value in str(source).split("|")
    }
    named = normalized(report)
    if shifts == {""}:
        return "absent"
    if named not in SHIFTS or not shifts.intersection(SHIFTS):
        return "unknown"
    return "matching" if named in shifts else "different"


def _competing_labels(labels: pd.Series) -> bool:
    # A generic report name cannot reveal a contradiction between two sources.
    return any(
        compare_names(left, right, same_service=True) not in EQUIVALENT | INCOMPLETE
        for left, right in combinations(labels.dropna().unique(), 2)
    )


def counterparts(
    reports: pd.DataFrame, catalogue: gpd.GeoDataFrame, imip: gpd.GeoDataFrame
) -> gpd.GeoDataFrame:
    """Compare every same-CCT observation in both editions from load_inputs.

    Reports have text KEY, cve_loc and nullable n_cct, n_turno and domicilio.
    SEP uses catalogue_year and cv_cct, IMIP edition, layer and source_record.
    Return one row per KEY and candidate_id, including nullable labels and
    original EPSG:6372 geometry. Only the matching SEP year is paired.
    """
    observations = _observations(catalogue, imip)
    columns = [*KEY, "cve_loc", "n_cct", "n_turno", "domicilio"]
    rows = observations.merge(reports[columns], on="clavecct")
    rows["paired"] = rows["source"].eq("sep") & rows["edition"].eq(
        rows["periodo"].map(CATALOGUE_YEAR)
    )
    rows["level_match"] = rows["source_level"].map(normalized).eq(rows["nivel"])
    rows["shift_comparison"] = [
        _shift(report, source)
        for report, source in zip(rows["n_turno"], rows["source_shift"], strict=True)
    ]
    rows["name_comparison"] = [
        compare_names(report, source, same_service=level)
        for report, source, level in zip(
            rows["n_cct"], rows["source_name"], rows["level_match"], strict=True
        )
    ]
    rows["ambiguous"] = rows.duplicated(
        [*KEY, "source", "edition", "source_level", "source_shift"], keep=False
    )
    # A catalogue can describe the centre without listing individual shifts.
    # Other shifts and unresolved aliases remain available for site comparison.
    service = rows["level_match"] & (
        rows["shift_comparison"].eq("matching")
        | (rows["source"].eq("sep") & rows["shift_comparison"].eq("absent"))
    )
    agreement = rows["name_comparison"].isin(EQUIVALENT)
    incomplete = rows["name_comparison"].isin(INCOMPLETE)
    conflict = service & ~(agreement | incomplete)
    neutral = rows.loc[service & incomplete]
    if not neutral.empty:
        conflict.loc[neutral.index] = neutral.groupby(KEY)["source_name"].transform(
            _competing_labels
        )
    rows["competing_identity"] = conflict.groupby([rows[k] for k in KEY]).transform(
        "any"
    )
    rows["correspondence"] = service & (
        agreement | (incomplete & ~rows["competing_identity"] & ~rows["ambiguous"])
    )
    return rows
