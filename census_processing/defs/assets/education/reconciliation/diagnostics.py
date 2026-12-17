"""Temporary, observation-level verification of the completed asset evaluation."""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

from census_processing.readers.formato_911 import KEY

if TYPE_CHECKING:
    from collections.abc import Iterator

    import geopandas as gpd


_REPORT_FIELDS = [
    "n_turno",
    "control",
    "subcontrol",
    "subnivel",
    "insc_t",
    "aula_u_t",
    "aula_aexi",
    "gpos_t",
    "enrollment_without_classrooms",
    "conafe_zero_classrooms",
    "classroom_count_missing",
]


def _value(value: object) -> object:
    """Keep names on nested address, face and code readings and emit JSON nulls."""
    as_dict = getattr(value, "_asdict", None)
    if callable(as_dict):
        value = as_dict()
    if isinstance(value, dict):
        return {key: _value(item) for key, item in value.items()}
    if isinstance(value, tuple | list):
        return [_value(item) for item in value]
    if pd.isna(value):
        return None
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, np.generic):
        return value.item()
    return value


def records(
    reports: pd.DataFrame,
    decisions: gpd.GeoDataFrame,
    observations: gpd.GeoDataFrame,
    *,
    cct: str | None,
) -> Iterator[dict]:
    """Yield one comparison per report and candidate, including empty reports.

    All geometries are hex WKB in EPSG:6372. geometry is the screened proposal,
    original_geometry the paired displacement reference, and decision_geometry
    the selected point repeated for comparison. Count measures once per KEY.
    """
    if cct is not None:
        observations = observations.loc[observations["clavecct"].eq(cct)]

    # Use only the paired catalogue, even for reports with another winner.
    paired = observations.loc[observations["paired"].isin([True])].reindex(
        columns=[*KEY, "inmueble_cv_codigo_postal"]
    )
    postal = paired.pop("inmueble_cv_codigo_postal").astype("string").str.strip()
    paired["paired_postal_code"] = postal.mask(postal.str.fullmatch("0*"))

    report_data = reports.reindex(columns=[*KEY, *_REPORT_FIELDS]).merge(
        paired, on=KEY, how="left", validate="one_to_one"
    )
    decisions = decisions.rename_geometry("decision_geometry")
    rows = (
        observations.drop(columns=_REPORT_FIELDS, errors="ignore")
        .merge(report_data, on=KEY, validate="many_to_one")
        .merge(
            decisions.drop(columns="location_reason"),
            on=KEY,
            validate="many_to_one",
        )
    )
    rows["candidate_count"] = rows.groupby(KEY)["source"].transform("count")
    rows["same_position_count"] = (
        rows.groupby([*KEY, rows.geometry.x, rows.geometry.y])["candidate_id"]
        .transform("size")
        .fillna(0)
        .astype(int)
    )
    export = rows.sort_values([*KEY, "candidate_id"]).to_wkb(hex=True)
    for values in export.itertuples(index=False, name=None):
        yield {
            "epsg": 6372,
            **{k: _value(v) for k, v in zip(export.columns, values, strict=True)},
        }
