import csv
import re
from pathlib import Path

import geopandas as gpd
import pandas as pd

from census_processing.readers.formato_911 import EDITIONS, KEY

FIELDS = [
    *KEY,
    "expected_name",
    "expected_address",
    "longitude",
    "latitude",
    "evidence_source",
    "justification",
    "boundary_explanation",
]


def _validate(row: dict[str, str], line: int) -> None:
    for field, text in row.items():
        if (field != "boundary_explanation" or text) and not any(
            char.isalnum() for char in text
        ):
            msg = f"Line {line}: missing or invalid {field}"
            raise ValueError(msg)
    if (
        row["periodo"] not in {edition.period for edition in EDITIONS}
        or not re.fullmatch(r"08[A-Z]{3}[0-9]{4}[A-Z]", row["clavecct"])
        or row["nivel"] not in {"PREESCOLAR", "PRIMARIA", "SECUNDARIA"}
        or not re.fullmatch(r"[1-9]", row["turno"])
    ):
        msg = f"Line {line}: invalid Juárez report key"
        raise ValueError(msg)
    # Use the same broad geographic limits as the SEP catalogue reader. The
    # municipal boundary and possible conflicts are checked against the dbt ref.
    for field, low, high in (("longitude", -119, -86), ("latitude", 14, 33)):
        if not re.fullmatch(r"[+-]?[0-9]+(?:\.[0-9]+)?", row[field]) or not (
            low <= float(row[field]) <= high
        ):
            msg = f"Line {line}: invalid {field} in EPSG:4326"
            raise ValueError(msg)


def read_location_corrections(path: Path) -> gpd.GeoDataFrame:
    """Load reviewed exceptions, preserving SQL types for a header-only CSV."""
    rows = []
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != FIELDS:
            msg = f"{path}: expected header {FIELDS}"
            raise ValueError(msg)
        for values in reader:
            if len(values) != len(FIELDS) or any("\x00" in value for value in values):
                msg = f"{path}: malformed row on line {reader.line_num}"
                raise ValueError(msg)
            row = dict(zip(FIELDS, (value.strip() for value in values), strict=True))
            _validate(row, reader.line_num)
            rows.append(row)

    frame = pd.DataFrame(rows, columns=FIELDS, dtype="string")
    if frame.duplicated(KEY).any():
        msg = f"{path}: duplicate location correction for {KEY}"
        raise ValueError(msg)
    frame = frame.astype({"longitude": "float64", "latitude": "float64"})
    points = gpd.points_from_xy(frame["longitude"], frame["latitude"], crs=4326)
    return gpd.GeoDataFrame(frame, geometry=points).to_crs(6372)
