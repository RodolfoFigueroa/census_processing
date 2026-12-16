"""Offline equivalents for the PostgreSQL operations in the SEP report model."""

import re
from decimal import Decimal
from sqlite3 import Connection

import pandas as pd
import shapely

from census_processing.readers.location_corrections import FIELDS
from tests.sql_helpers import DBT, render_sql, sqlite_sql

MODEL = (DBT / "models/education/sep_formato_911.sql").read_text()


def _numeric(token: str) -> str:
    # SQLite's numeric affinity would round high-precision positions to floats.
    integer, _, fraction = format(Decimal(token), "f").partition(".")
    return integer + "." + fraction.rstrip("0")


def _covers(boundary: bytes | None, point: bytes | None) -> bool | None:
    if boundary is None or point is None:
        return None
    return bool(shapely.from_wkb(boundary).covers(shapely.from_wkb(point)))


def _distance(a: bytes | None, b: bytes | None) -> float | None:
    if a is None or b is None:
        return None
    return float(shapely.from_wkb(a).distance(shapely.from_wkb(b)))


def register_education_sql(connection: Connection) -> None:
    connection.create_function("ST_Covers", 2, _covers)
    connection.create_function("ST_Distance", 2, _distance)
    connection.create_function("ST_Equals", 2, lambda a, b: _distance(a, b) == 0)
    connection.create_function("exact_numeric", 1, _numeric)
    connection.create_function(
        "translate",
        3,
        lambda value, src, dest: value.translate(str.maketrans(src, dest)),
    )
    connection.create_function(
        "regexp_replace", 4, lambda text, pattern, repl, _: re.sub(pattern, repl, text)
    )
    connection.create_function(
        "regexp", 2, lambda pattern, value: bool(re.search(pattern, value))
    )


def report_sql(**thresholds: int) -> str:
    # Spatial index configuration is verified separately in the contract tests.
    query = sqlite_sql(render_sql(MODEL.split("}}", 1)[1], variables=thresholds))
    return re.sub(r"cast\((\w+\.\w+) as numeric\)", r"exact_numeric(\1)", query)


def replace_corrections(connection: Connection, frame: pd.DataFrame) -> None:
    """Stand in for postgres_manager, using WKB for staged points."""
    frame.to_sql("corrections", connection, index=False, if_exists="replace")
    connection.executescript("""
        drop table if exists staging.location_corrections_prepared;
        create table staging.location_corrections_prepared as select * from corrections;
    """)


def stage_education(
    connection: Connection,
    reports: pd.DataFrame,
    entries: pd.DataFrame | None = None,
    boundary: pd.DataFrame | None = None,
    imip: pd.DataFrame | None = None,
) -> None:
    """Stage synthetic reports and optional catalogue and municipality WKB."""
    register_education_sql(connection)
    entries = pd.DataFrame() if entries is None else entries.copy()
    for field in (
        "catalogue_year",
        "cv_cct",
        "longitud",
        "latitud",
        "geometry",
        "c_nombre",
        "inmueble_c_vialidad_principal",
        "inmueble_n_extnum",
        "inmueble_c_extalf",
        "inmueble_n_intnum",
        "inmueble_c_intalf",
        "inmueble_c_nom_asen",
        "inmueble_cv_loc",
        "tiponivelsub_c_servicion2",
    ):
        if field not in entries:
            entries[field] = None
    if imip is None:
        imip = pd.DataFrame(
            columns=[
                "clave",
                "nivel",
                "turno",
                "nombre",
                "direccion",
                "geometry",
                "edition",
                "layer",
                "source_record",
                "unknown_shift",
            ]
        )
    if boundary is None:
        boundary = pd.DataFrame(
            {"cvegeo": ["08037"], "geometry": [shapely.box(0, 0, 100, 100).wkb]}
        )
    reports.to_sql("reports", connection, index=False)
    entries.to_sql("entries", connection, index=False)
    imip.to_sql("municipal", connection, index=False)
    boundary.to_sql("geometry_2020_mun", connection, index=False)
    connection.executescript("""
        attach database ':memory:' as staging;
        create table staging.sep_formato_911_prepared as select * from reports;
        create table staging.sep_centros_trabajo_prepared as select * from entries;
        create table staging.imip_prepared as select * from municipal;
    """)
    replace_corrections(connection, pd.DataFrame(columns=[*FIELDS, "geometry"]))
