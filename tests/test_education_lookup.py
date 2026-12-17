from pathlib import Path
from sqlite3 import Row

import geopandas as gpd
import pandas as pd

from census_processing.defs.assets.education.centros_trabajo import (
    sep_centros_trabajo_prepared,
)
from census_processing.defs.assets.education.formato_911 import sep_formato_911_prepared
from census_processing.defs.assets.education.reconciliation.assets import REPORT_SQL
from census_processing.readers.formato_911 import KEY
from tests.centros_trabajo_helpers import write_catalogue
from tests.education_sql import report_sql, stage_decision, stage_education
from tests.formato_911_helpers import write_archive
from tests.sql_helpers import DBT, render_sql, sqlite_database, sqlite_sql

EDUCATION = DBT / "models/education"


def _lookup(
    *,
    zip_2024_2025: Path,
    zip_2025_2026: Path,
    catalogue_2024: Path,
    catalogue_2025: Path,
) -> list[dict[str, object]]:
    reports = sep_formato_911_prepared(zip_2024_2025, zip_2025_2026)
    entries = sep_centros_trabajo_prepared(catalogue_2024, catalogue_2025)
    assert isinstance(reports, pd.DataFrame)
    assert isinstance(entries, gpd.GeoDataFrame)
    with sqlite_database() as connection:
        stage_education(connection, reports, entries.to_wkb())
        scoped = pd.read_sql(sqlite_sql(REPORT_SQL), connection)
        for row in scoped.to_dict("records"):
            stage_decision(
                connection,
                {field: row[field] for field in KEY},
                (None, "unresolved", None, "missing_identity", None),
            )
        entries_sql = (EDUCATION / "sep_centros_trabajo.sql").read_text()
        connection.execute("create table sep_formato_911 as " + report_sql())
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
            select f.*, c.cv_cct as matched_cct, c.geometry as published_geometry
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


def test_consumer_lookup_by_edition_and_shift(tmp_path: Path) -> None:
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
    rows = _lookup(
        zip_2024_2025=write_archive(tmp_path, "I2425", shifts),
        zip_2025_2026=write_archive(tmp_path, "I2526", [{}, conafe]),
        catalogue_2024=write_catalogue(tmp_path, 2024, [{"inmueble_cv_mun": "999"}]),
        catalogue_2025=write_catalogue(tmp_path, 2025, [invalid, later]),
    )
    morning, afternoon, unmatched, unusable, located = rows
    assert all(r["geometry"] == r["published_geometry"] for r in rows)
    assert all(r["location_status"] == "unassessed" for r in rows)
    assert unmatched["location_reason"] == "missing_entry"
    assert unusable["location_reason"] == "unusable_point"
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
    assert unmatched["aula_u_t"] is None
    assert unmatched["classroom_count_missing"]
    assert unmatched["enrollment_without_classrooms"] is None
    assert unusable["matched_cct"] == "01TEST0001"
    assert unusable["geometry"] is None
    assert located["matched_cct"] == "02LATER"
    assert located["geometry"] is not None


def test_classroom_flags_independent_of_location(tmp_path: Path) -> None:
    conafe = {
        "ENTIDAD": "8",
        "MUNICIPIO": "37",
        "LOCALIDAD": "1",
        "CLAVECCT": "08TEST0001",
        "NIVEL": "SECUNDARIA",
        "SUBNIVEL": "SECUNDARIA CONAFE",
        "AULA_U_T": "0",
        "AULA_AEXI": "0",
        "GPOS_T": "1",
        "INSC_T": "25",
        "INS_T": "25",
    }
    outside = conafe | {"ENTIDAD": "01", "CLAVECCT": "01TEST0001"}
    preschool = outside | {"NIVEL": "PREESCOLAR", "SUBNIVEL": "PREESCOLAR CONAFE"}
    rows = _lookup(
        zip_2024_2025=write_archive(tmp_path, "I2425", [outside, preschool]),
        zip_2025_2026=write_archive(tmp_path, "I2526", [conafe]),
        catalogue_2024=write_catalogue(tmp_path, 2024, [{}]),
        catalogue_2025=write_catalogue(tmp_path, 2025, [{"cv_cct": "08TEST0001"}]),
    )
    assert rows[2]["location_status"] == "unresolved"
    assert rows[2]["location_reason"] == "missing_identity"
    assert rows[2]["published_geometry"] == rows[0]["geometry"]
    assert [(r["cve_loc"], r["nivel"], r["geometry"] is None) for r in rows] == [
        ("010370001", "PREESCOLAR", False),
        ("010370001", "SECUNDARIA", False),
        ("080370001", "SECUNDARIA", True),
    ]
    for row in rows:
        assert row["enrollment_without_classrooms"]
        assert row["conafe_zero_classrooms"]
        assert row["classroom_count_missing"] == 0
        assert row["aula_u_t"] == row["aula_aexi"] == 0
