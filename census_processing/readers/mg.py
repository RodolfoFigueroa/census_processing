"""Stream 2020 Marco Geoestadístico observations without extracting state ZIPs."""

import re
import warnings
import zlib
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from zipfile import BadZipFile, ZipFile

import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa
import pyogrio
import shapely
from cfc_dagster_utils.managers.postgres import FrameBatches
from pyproj import CRS

Layer = Literal["fm", "sip"]
_STATES = tuple(f"{n:02d}" for n in range(1, 33))
_BATCH_SIZE = 32_768
_WIDTHS = {"cve_ent": 2, "cve_mun": 3, "cve_loc": 4, "cve_ageb": 4, "cve_mza": 3}
_ATTRIBUTES = {
    "fm": (
        "cvevial",
        "cveseg",
        "cveft",
        "nomvial",
        "tipovial",
        *(
            f"{name}{i}"
            for i in range(1, 4)
            for name in ("cvevial", "cveseg", "cveref", "tipovr", "nomref")
        ),
    ),
    "sip": ("condicion", "geografico", "nomserv", "tipo", "cve_serv", "ambito"),
}
_INTEGERS = {"cveft", "cveref1", "cveref2", "cveref3", "cve_serv"}
_GEOMETRIES = {"fm": ("LineString", "MultiLineString"), "sip": ("Point",)}


@dataclass(frozen=True)
class _Source:
    path: str
    state: str
    layer: Layer
    encoding: str
    dbf_rows: int
    shx_rows: int


class _InvalidLayerError(ValueError):
    """A diagnostic safe to include in the load log."""


@contextmanager
def _diagnostics(state: str, layer: Layer) -> Generator[None]:
    try:
        yield
    except _InvalidLayerError as error:
        msg = f"State {state} {layer}: {error}"
        raise ValueError(msg) from None
    except (
        BadZipFile,
        EOFError,
        OSError,
        RuntimeError,
        ValueError,
        shapely.errors.ShapelyError,
        zlib.error,
    ) as error:
        # Native reader and ZIP errors can contain paths and feature identifiers.
        msg = f"State {state} {layer}: unreadable input ({type(error).__name__})"
        raise ValueError(msg) from None


def _encoding(raw: bytes) -> str:
    match raw.strip().upper().replace(b"-", b"").replace(b" ", b""):
        case b"UTF8":
            return "UTF-8"
        case b"ISO88591" | b"LATIN1":
            return "ISO-8859-1"
        case _:
            msg = "Unsupported CPG encoding"
            raise _InvalidLayerError(msg)


def _inspect(directory: Path, layer: Layer, state: str) -> _Source:
    with _diagnostics(state, layer):
        paths = list(directory.glob(f"{state}_*.zip"))
        if len(paths) != 1:
            msg = f"Expected one state ZIP, found {len(paths)}"
            raise _InvalidLayerError(msg)
        path = paths[0]
        stem = f"{path.stem}/{state}{layer}"
        with ZipFile(path) as archive:
            members = [
                name
                for name in archive.namelist()
                if "__MACOSX" not in Path(name).parts
                and not Path(name).name.startswith("._")
            ]
            for suffix in ("shp", "shx", "dbf", "prj", "cpg"):
                expected = f"{stem}.{suffix}"
                matches = [
                    name
                    for name in members
                    if re.fullmatch(
                        rf"[0-9]{{2}}{layer}\.{suffix}", Path(name).name, re.IGNORECASE
                    )
                ]
                if matches != [expected] or not archive.getinfo(expected).file_size:
                    msg = f"Expected one nonempty .{suffix} in matching state folder"
                    raise _InvalidLayerError(msg)
            encoding = _encoding(archive.read(f"{stem}.cpg"))
            with archive.open(f"{stem}.dbf") as dbf:
                header = dbf.read(32)
            if len(header) != 32:
                msg = "Truncated DBF header"
                raise _InvalidLayerError(msg)
            dbf_rows = int.from_bytes(header[4:8], "little")
            shx_rows, remainder = divmod(
                archive.getinfo(f"{stem}.shx").file_size - 100, 8
            )
            if shx_rows < 0 or remainder:
                msg = "Invalid SHX length"
                raise _InvalidLayerError(msg)
        return _Source(
            f"/vsizip/{path.resolve()}/{stem}.shp",
            state,
            layer,
            encoding,
            dbf_rows,
            shx_rows,
        )


def _source_crs(declared: str | None) -> CRS:
    if not declared:
        msg = "Missing CRS"
        raise _InvalidLayerError(msg)
    crs = CRS.from_user_input(declared)
    target = CRS.from_epsg(6372)
    # The observed alternative uses ITRF2008 (EPSG:8999) with the same
    # Lambert projection. Only that definition may use the approximate operation.
    if crs == target or (
        crs.is_projected
        and crs.geodetic_crs is not None
        and crs.geodetic_crs.equals(CRS.from_epsg(8999), ignore_axis_order=True)
        and crs.coordinate_operation == target.coordinate_operation
        and all(axis.unit_name == "metre" for axis in crs.axis_info)
    ):
        return crs
    msg = "Unverified source CRS"
    raise _InvalidLayerError(msg)


def _check_schema(schema: pa.Schema, fields: tuple[str, ...]) -> None:
    expected = {*(field.upper() for field in fields), "wkb_geometry"}
    if len(schema) != len(expected) or set(schema.names) != expected:
        missing = sorted(expected.difference(schema.names))
        msg = f"Unexpected field layout, missing {missing}"
        raise _InvalidLayerError(msg)
    if schema.field("wkb_geometry").type != pa.binary():
        msg = "Expected binary geometry"
        raise _InvalidLayerError(msg)
    for field in fields:
        dtype = schema.field(field.upper()).type
        allowed = (pa.int32(), pa.int64()) if field in _INTEGERS else (pa.string(),)
        if dtype not in allowed:
            msg = f"Unexpected type for {field}"
            raise _InvalidLayerError(msg)


def _values(name: str, values: pa.Array) -> pd.Series:
    try:
        values.validate(full=True)
        if name in _INTEGERS:
            return pd.Series(values.cast(pa.int32(), safe=True), dtype="Int32")
        text = pd.Series(values, dtype="string[pyarrow]")
        if text.str.contains("\ufffd", regex=False).any():
            msg = f"Damaged encoding in {name}"
            raise _InvalidLayerError(msg)
        return text.mask(text.str.strip().eq(""))
    except pa.ArrowInvalid:
        msg = f"Invalid values in {name}"
        raise _InvalidLayerError(msg) from None


def _check_codes(frame: gpd.GeoDataFrame, source: _Source) -> None:
    if not frame["cve_ent"].eq(source.state).all():
        msg = "Wrong state in cve_ent"
        raise _InvalidLayerError(msg)
    for field, width in _WIDTHS.items():
        codes = frame[field]
        optional = source.layer == "sip" and field in {"cve_ageb", "cve_mza"}
        if not codes.str.len().eq(width).fillna(optional).all():
            msg = f"Missing or incorrect width for {field}"
            raise _InvalidLayerError(msg)
    if (frame["cve_ageb"].isna() & frame["cve_mza"].notna()).any():
        msg = "cve_mza without cve_ageb"
        raise _InvalidLayerError(msg)
    combined = frame["cve_ent"] + frame["cve_mun"] + frame["cve_loc"]
    combined += frame["cve_ageb"].fillna("") + frame["cve_mza"].fillna("")
    if frame["cvegeo"].isna().any() or not frame["cvegeo"].eq(combined).all():
        msg = "cvegeo disagrees with geographic components"
        raise _InvalidLayerError(msg)


def _check_geometry(frame: gpd.GeoDataFrame, layer: Layer) -> None:
    shapes = frame.geometry.to_numpy()
    coordinates = shapely.get_coordinates(
        shapes,
        include_z=bool(shapely.has_z(shapes).any()),
        include_m=bool(shapely.has_m(shapes).any()),
    )
    if (
        not frame.geom_type.isin(_GEOMETRIES[layer]).all()
        or frame.is_empty.any()
        or not np.isfinite(coordinates).all()
        or not frame.is_valid.all()
    ):
        msg = "Missing, invalid, empty, nonfinite or wrong geometry type"
        raise _InvalidLayerError(msg)


def _batches(reader: pa.RecordBatchReader) -> Generator[pa.RecordBatch]:
    while True:
        # GDAL can return a coerced integer (including zero) after a parse
        # warning. Raising inside its C callback does not abort the read.
        with warnings.catch_warnings(record=True) as notices:
            warnings.simplefilter("always", RuntimeWarning)
            batch = next(reader, None)
        if notices:
            match = re.search(r"of field \w+\.(\w+)", str(notices[0].message))
            field = f" in {match[1].lower()}" if match else ""
            msg = f"Damaged input{field}"
            raise _InvalidLayerError(msg)
        if batch is None:
            return
        if batch.num_rows > _BATCH_SIZE:
            msg = "Oversized Arrow batch"
            raise _InvalidLayerError(msg)
        yield batch


def _frame(
    batch: pa.RecordBatch, fields: tuple[str, ...], source: _Source, crs: CRS
) -> gpd.GeoDataFrame:
    columns = {name: _values(name, batch[name.upper()]) for name in fields}
    geometry = gpd.GeoSeries.from_wkb(
        batch["wkb_geometry"].to_numpy(zero_copy_only=False), crs=crs
    )
    frame = gpd.GeoDataFrame(columns, geometry=geometry)
    _check_codes(frame, source)
    del frame["cve_ent"]
    _check_geometry(frame, source.layer)
    projected = frame.to_crs(6372)
    _check_geometry(projected, source.layer)
    return projected


def _read(source: _Source) -> Generator[gpd.GeoDataFrame]:
    fields = ("cvegeo", *_WIDTHS, *_ATTRIBUTES[source.layer])
    seen: set[tuple[str, int]] = set()
    rows = 0
    with (
        _diagnostics(source.state, source.layer),
        pyogrio.open_arrow(
            source.path,
            encoding=source.encoding,
            use_pyarrow=True,
            batch_size=_BATCH_SIZE,
        ) as (metadata, reader),
    ):
        crs = _source_crs(metadata["crs"])
        _check_schema(reader.schema, fields)
        for batch in _batches(reader):
            frame = _frame(batch, fields, source, crs)
            if source.layer == "fm":
                if frame["cveft"].isna().any():
                    msg = "Missing cveft"
                    raise _InvalidLayerError(msg)
                seen.update(zip(frame["cvegeo"], frame["cveft"], strict=True))
                if len(seen) != rows + len(frame):
                    msg = "Duplicate (cvegeo, cveft)"
                    raise _InvalidLayerError(msg)
            rows += len(frame)
            yield frame
        if not rows == source.dbf_rows == source.shx_rows:
            msg = (
                f"Row count mismatch: DBF {source.dbf_rows}, "
                f"SHX {source.shx_rows}, read {rows}"
            )
            raise _InvalidLayerError(msg)


def read_mg_state(
    geometry_dir: Path, layer: Layer, state: str
) -> Generator[gpd.GeoDataFrame]:
    """Read a single state offline with the same validation used by staging."""
    if state not in _STATES:
        msg = "State must be a code from 01 to 32"
        raise ValueError(msg)
    yield from _read(_inspect(geometry_dir, layer, state))


def mg_batches(geometry_dir: Path, layer: Layer) -> FrameBatches:
    """Inventory all states before the first yield on every load attempt."""

    def open_batches() -> Generator[gpd.GeoDataFrame]:
        sources = [_inspect(geometry_dir, layer, state) for state in _STATES]
        for source in sources:
            yield from _read(source)

    return FrameBatches(open_batches=open_batches)
