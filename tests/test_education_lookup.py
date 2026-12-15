from pathlib import Path
from sqlite3 import Row

import geopandas as gpd
import pandas as pd

from census_processing.defs.assets.education.centros_trabajo import (
    sep_centros_trabajo_prepared,
)
from census_processing.defs.assets.education.formato_911 import sep_formato_911_prepared
from census_processing.defs.resources import PathResource
from tests.centros_trabajo_helpers import write_catalogue
from tests.formato_911_helpers import write_archive
from tests.sql_helpers import DBT, render_sql, sqlite_database

EDUCATION = DBT / "models/education"


def _lookup(resource: PathResource) -> list[dict[str, object]]:
    reports = sep_formato_911_prepared(path_resource=resource)
    entries = sep_centros_trabajo_prepared(path_resource=resource)
    assert isinstance(reports, pd.DataFrame)
    assert isinstance(entries, gpd.GeoDataFrame)
    with sqlite_database() as connection:
        reports.to_sql("reports", connection, index=False)
        # Carry the projected point as opaque bytes through SQLite.
        entries.to_wkb().to_sql("entries", connection, index=False)
        connection.executescript("""
            attach database ':memory:' as staging;
            create table staging.sep_formato_911_prepared as select * from reports;
            create table staging.sep_centros_trabajo_prepared as select * from entries;
        """)
        reports_sql = (EDUCATION / "sep_formato_911.sql").read_text()
        entries_sql = (EDUCATION / "sep_centros_trabajo.sql").read_text()
        connection.execute("create table sep_formato_911 as " + render_sql(reports_sql))
        # Skip the PostGIS index config, as in the catalogue selection test.
        connection.execute(
            "create table sep_centros_trabajo as "
            + render_sql(entries_sql.split("}}", 1)[1])
        )
        before = connection.execute(
            "select * from sep_formato_911 order by periodo, clavecct, nivel, turno"
        ).fetchall()
        connection.row_factory = Row
        joined = connection.execute("""
            select f.*, c.cv_cct as matched_cct, c.geometry
            from sep_formato_911 as f
            left join sep_centros_trabajo as c
              on c.cv_cct = f.clavecct
             and c.catalogue_year = case f.periodo
                   when 'I2425' then 2024
                   when 'I2526' then 2025
                 end
            order by f.periodo, f.clavecct, f.nivel, f.turno
        """).fetchall()
        assert [row[:-2] for row in joined] == before
        return [dict(row) for row in joined]


def test_consumer_lookup_across_rebuilds(tmp_path: Path) -> None:
    resource = PathResource(in_path=str(tmp_path), config_path=str(tmp_path))
    shifts = [
        {"AULA_AEXI": "6", "AULA_U_T": "6", "GPOS_T": "6", "INSC_T": "53"},
        {
            "TURNO": "2",
            "AULA_AEXI": "6",
            "AULA_U_T": "3",
            "GPOS_T": "3",
            "INSC_T": "11",
        },
        {"CLAVECCT": "02LATER"},
    ]
    conafe = {
        "CLAVECCT": "02LATER",
        "SUBNIVEL": "PRIMARIA CONAFE",
        "AULA_AEXI": "0",
        "AULA_U_T": "0",
        "GPOS_T": "1",
        "INSC_T": "7",
    }
    later = {"cv_cct": "02LATER", "latitud": "20"}
    invalid = {"longitud": "0"}
    write_archive(tmp_path, "I2425", shifts)
    write_archive(tmp_path, "I2526", [{}, conafe])
    write_catalogue(tmp_path, 2024, [{"inmueble_cv_mun": "999"}])
    write_catalogue(tmp_path, 2025, [invalid, later])

    rows = _lookup(resource)
    morning, afternoon, unmatched, unusable, located = rows
    assert [(r["periodo"], r["clavecct"], r["turno"]) for r in rows] == [
        ("I2425", "01TEST0001", "1"),
        ("I2425", "01TEST0001", "2"),
        ("I2425", "02LATER", "1"),
        ("I2526", "01TEST0001", "1"),
        ("I2526", "02LATER", "1"),
    ]
    assert [
        (r["aula_aexi"], r["aula_u_t"], r["gpos_t"], r["insc_t"])
        for r in (morning, afternoon, located)
    ] == [(6, 6, 6, 53), (6, 3, 3, 11), (0, 0, 1, 7)]
    assert morning["matched_cct"] == afternoon["matched_cct"] == "01TEST0001"
    assert morning["geometry"] is not None
    assert morning["geometry"] == afternoon["geometry"]
    assert unmatched["matched_cct"] is None
    assert unmatched["geometry"] is None
    assert unusable["matched_cct"] == "01TEST0001"
    assert unusable["geometry"] is None
    assert located["matched_cct"] == "02LATER"
    assert located["geometry"] is not None

    assert _lookup(resource) == rows
    write_archive(tmp_path, "I2425", shifts[::-1])
    write_catalogue(tmp_path, 2025, [later, invalid])
    assert _lookup(resource) == rows

    # Correct the invalid pair to a point shared by two CCTs in 2025.
    write_catalogue(tmp_path, 2025, [later, {"latitud": "20"}])
    assert _lookup(resource) == [
        morning,
        afternoon,
        unmatched,
        unusable | {"geometry": located["geometry"]},
        located,
    ]
