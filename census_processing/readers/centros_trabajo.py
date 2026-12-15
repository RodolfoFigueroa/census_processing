import csv
from collections import Counter
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyarrow as pa
import pyarrow.csv as arrow_csv

EDITIONS = {2024: "Catalogo_SIC_2024.csv", 2025: "CNCT_DA_2025_13112025.csv"}
RENAMES_2025 = {
    "inmueble_latitud": "latitud",
    "inmueble_longitud": "longitud",
    "c_turno_01": "c_turno_1",
    "c_turno_02": "c_turno_2",
    "c_turno_03": "c_turno_3",
}


def _points(frame: pd.DataFrame) -> gpd.GeoSeries:
    lon = pd.to_numeric(frame["longitud"], errors="coerce")
    lat = pd.to_numeric(frame["latitud"], errors="coerce")
    valid = lon.between(-119, -86) & lat.between(14, 33)
    # SEP does not specify the datum. Assume WGS 84 for these two editions.
    points = gpd.GeoSeries(
        gpd.points_from_xy(lon[valid], lat[valid]),
        index=frame.index[valid],
        crs=4326,
    )
    return points.to_crs(6372)


def read_catalogue(path: Path, year: int) -> gpd.GeoDataFrame:
    """Read an entire SEP directory edition, preserving the published text."""
    with path.open(encoding="utf-8-sig", newline="") as stream:
        header = next(csv.reader(stream), [])
    aliases = RENAMES_2025 if year == 2025 else {}
    names = [aliases.get(name.lower(), name.lower()) for name in header]
    collisions = [name for name, count in Counter(names).items() if count > 1]
    if collisions:
        msg = f"{path.name}: duplicate or colliding names {collisions}"
        raise ValueError(msg)
    required = {"cv_cct", "latitud", "longitud", "tiponivelsub_c_servicion2"}
    if missing := required.difference(names):
        msg = f"{path.name}: missing {sorted(missing)}"
        raise ValueError(msg)
    width = {2024: 83, 2025: 38}[year]
    if len(names) != width:
        msg = f"{path.name}: unexpected column count {len(names)}, expected {width}"
        raise ValueError(msg)

    table = arrow_csv.read_csv(
        path,
        parse_options=arrow_csv.ParseOptions(newlines_in_values=True),
        convert_options=arrow_csv.ConvertOptions(
            column_types=dict.fromkeys(header, pa.string()),
        ),
    )
    frame = table.to_pandas(types_mapper=lambda _: pd.StringDtype())
    frame.columns = names
    if frame.empty:
        msg = f"{path.name}: empty catalogue"
        raise ValueError(msg)
    duplicates = frame["cv_cct"].duplicated(keep=False)
    if duplicates.any():
        sample = frame.loc[duplicates, "cv_cct"].drop_duplicates().head().tolist()
        msg = f"{path.name}: duplicate catalogue keys in {year}: {sample}"
        raise ValueError(msg)
    frame["catalogue_year"] = pd.Series(year, index=frame.index, dtype="int32")
    return gpd.GeoDataFrame(frame, geometry=_points(frame))
