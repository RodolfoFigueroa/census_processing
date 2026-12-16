"""Municipal school locations from the Instituto Municipal de Investigación y
Planeación de Ciudad Juárez (IMIP). Layer labels do not establish survey dates.
"""

import re
from io import BytesIO
from pathlib import Path
from zipfile import BadZipFile, ZipFile

import geopandas as gpd
import pandas as pd

ARCHIVES = {
    "preescolar": "Preescolares.zip",
    "primaria": "Primarias.zip",
    "secundaria": "Secundarias.zip",
}
FIELDS = {"ID", "CLAVE", "Turno", "NOMBRE", "DIRECCION", "MODALIDAD", "TALUMNOS"}
SHIFTS = {"MATUTINO", "VESPERTINO", "NOCTURNO", "DISCONTINUO"}


def _layer_info(names: list[str], level: str) -> tuple[str, str]:
    shapes = [name for name in names if name.lower().endswith(".shp")]
    if len(shapes) != 1:
        msg = "Expected exactly one shapefile"
        raise ValueError(msg)
    layer = Path(shapes[0]).stem
    label, _, edition = layer.rpartition("_")
    if label.lower().removesuffix("s") != level or not re.fullmatch(
        r"\d{4}-\d{4}", edition
    ):
        msg = f"Unexpected {level} layer name: {layer}"
        raise ValueError(msg)
    return layer, edition


def _read_points(data: bytes, level: str) -> gpd.GeoDataFrame:
    with ZipFile(BytesIO(data)) as archive:
        names = archive.namelist()
        layer, edition = _layer_info(names, level)
        for suffix in (".shp", ".dbf", ".shx", ".prj", ".cpg"):
            member = layer + suffix
            if names.count(member) != 1 or not archive.getinfo(member).file_size:
                msg = f"Expected one nonempty {member}"
                raise ValueError(msg)
        if archive.read(layer + ".cpg").strip().upper() != b"UTF-8":
            msg = f"{layer}.cpg must declare UTF-8"
            raise ValueError(msg)
        if corrupt := archive.testzip():
            msg = f"Corrupt member {corrupt}"
            raise ValueError(msg)

    points = gpd.read_file(
        BytesIO(data), engine="pyogrio", encoding="UTF-8", fid_as_index=True
    )
    if missing := FIELDS.difference(points.columns):
        msg = f"Missing fields {sorted(missing)}"
        raise ValueError(msg)
    if points.crs is None or points.crs.to_epsg() != 32613:
        msg = f"Expected EPSG:32613 in {layer}.prj, found {points.crs}"
        raise ValueError(msg)
    if (
        points.empty
        or not points.geom_type.eq("Point").all()
        or points.is_empty.any()
        or not points.is_valid.all()
    ):
        msg = "Expected a nonempty layer of valid Points"
        raise ValueError(msg)
    projected = points.to_crs(6372)
    if not projected.is_valid.all():
        msg = "Invalid coordinates after projection to EPSG:6372"
        raise ValueError(msg)
    projected.columns = projected.columns.str.lower()
    projected["layer"] = layer
    projected["edition"] = edition
    projected["nivel"] = level.upper()
    return projected


def read_imip(directory: Path) -> gpd.GeoDataFrame:
    """Read the three school layers for a single IMIP edition."""
    frames = []
    for level, name in ARCHIVES.items():
        try:
            points = _read_points((directory / name).read_bytes(), level)
        except (BadZipFile, RuntimeError, ValueError) as error:
            msg = f"{name}: {error}"
            raise ValueError(msg) from error
        # Shapefile FIDs are zero-based. Keep the original ID as a separate field.
        points["source_record"] = points.index + 1
        frames.append(points)

    result = gpd.GeoDataFrame(pd.concat(frames, ignore_index=True), geometry="geometry")
    editions = result["edition"].unique()
    if len(editions) != 1:
        msg = f"Mixed IMIP layer editions: {sorted(editions)}"
        raise ValueError(msg)
    result["ambiguous_triple"] = result.duplicated(
        ["clave", "nivel", "turno"], keep=False
    )
    result["unknown_shift"] = ~result["turno"].isin(SHIFTS)
    return result
