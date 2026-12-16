from pathlib import Path

import pandas as pd
import pytest

from census_processing.readers import centros_trabajo, formato_911
from census_processing.school_locations.inventory import (
    audit,
    check_preservation,
    read_inventory,
)
from tests.centros_trabajo_helpers import write_catalogue
from tests.formato_911_helpers import write_archive
from tests.sql_helpers import render_sql, sqlite_database

JUAREZ = {
    "ENTIDAD": "08",
    "MUNICIPIO": "037",
    "N_MUNICIPI": "JUÁREZ",
    "LOCALIDAD": "0001",
    "CONTROL": "PÚBLICO",
    "INSC_T": "3",
    "GPOS_T": "1",
    "AULA_U_T": "2",
}


@pytest.fixture
def directory(tmp_path: Path) -> Path:
    write_archive(
        tmp_path,
        "I2425",
        [
            JUAREZ | {"SUBNIVEL": "DESCONOCIDO"},
            JUAREZ | {"TURNO": "2", "INSC_T": "4", "AULA_U_T": ""},
            JUAREZ
            | {
                "CLAVECCT": "B",
                "NIVEL": "PREESCOLAR",
                "SUBNIVEL": "PREESCOLAR CENDI",
                "CONTROL": "PRIVADO",
                "LOCALIDAD": "0613",
            },
            JUAREZ | {"CLAVECCT": "C", "NIVEL": "SECUNDARIA"},
            JUAREZ | {"CLAVECCT": "D", "NIVEL": "INICIAL"},
            JUAREZ | {"CLAVECCT": "E", "ENTIDAD": "15"},
            JUAREZ | {"CLAVECCT": "F", "MUNICIPIO": "038"},
        ],
    )
    write_archive(tmp_path, "I2526", [JUAREZ, JUAREZ | {"CLAVECCT": "B"}])
    cluster = {"latitud": "31.74650", "longitud": "-106.485000"}
    write_catalogue(
        tmp_path,
        2024,
        [
            cluster
            | {
                "inmueble_cv_mun": "999",
                "c_estatus": "INACTIVO",
                "c_turno_1": "NOCTURNO",
                "tiponivelsub_c_servicion2": "INICIAL",
            },
            cluster | {"cv_cct": "B"},
            cluster | {"cv_cct": "C", "longitud": "-106.4850000000000001"},
        ],
    )
    write_catalogue(tmp_path, 2025, [{"longitud": "0"}])
    return tmp_path / "sep"


def test_paired_inventory_matches_offline_sql(directory: Path) -> None:
    inventory = read_inventory(directory)
    assert inventory["position"].tolist() == [
        "cluster",
        "cluster",
        "cluster",
        "other",
        "unusable",
        "missing",
    ]
    reports = formato_911.read_formato_911(directory)
    assert len(reports.columns) == 156
    entries = pd.concat(
        centros_trabajo.read_catalogue(directory / name, year)
        for year, name in centros_trabajo.EDITIONS.items()
    )
    with sqlite_database() as db:
        reports.to_sql("reports", db, index=False)
        entries.to_wkb().to_sql("entries", db, index=False)
        inventory.drop(columns=["published_geometry", "position"]).to_sql(
            "inventory", db, index=False
        )
        expected = db.execute(
            render_sql("""
            select f.*,
                   case f.periodo when 'I2425' then 2024 when 'I2526' then 2025 end,
                   c.cv_cct, c.longitud, c.latitud
            from reports f
            left join entries c on f.clavecct = c.cv_cct
              and c.catalogue_year = case f.periodo
                  when 'I2425' then 2024 when 'I2526' then 2025 end
            where f.entidad = '08' and f.municipio = '037'
              and f.nivel in {{ sep_education_levels() }}
            order by periodo, clavecct, nivel, turno
        """)
        ).fetchall()
        actual = db.execute(
            "select * from inventory order by periodo, clavecct, nivel, turno"
        ).fetchall()
        assert actual == expected


def test_audit_summarizes_reports_by_cycle(directory: Path) -> None:
    result = audit(directory)
    cycles = result["cycles"]
    assert isinstance(cycles, dict)
    assert cycles["I2425"]["outside_0001"] == 1
    assert cycles["I2425"]["positions"]["cluster"] == {
        "reports": 3,
        "ccts": 2,
        "pupils": 10,
        "groups": 3,
        "classroom_uses": 4,
    }


def test_duplicate_reports_and_catalogue_entries_fail(directory: Path) -> None:
    write_catalogue(directory.parent, 2024, [{}, {}])
    with pytest.raises(ValueError, match="duplicate catalogue keys"):
        read_inventory(directory)
    write_archive(directory.parent, "I2425", [JUAREZ, JUAREZ])
    with pytest.raises(ValueError, match="duplicate Formato 911 keys"):
        read_inventory(directory)


def test_checks_detect_offsetting_errors(directory: Path) -> None:
    before = formato_911.read_formato_911(directory).iloc[:2]
    check_preservation(before, before.iloc[::-1])
    with pytest.raises(ValueError, match="Duplicate"):
        check_preservation(before, before.iloc[[0, 0]])
    with pytest.raises(ValueError, match="keys changed"):
        check_preservation(before, before.iloc[:1])
    with pytest.raises(ValueError, match="null counts changed"):
        check_preservation(before, before.fillna({"aula_u_t": 0}))
    with pytest.raises(ValueError, match="values changed"):
        check_preservation(before, before.assign(insc_t=before["insc_t"].array[::-1]))
