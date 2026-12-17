from collections import Counter
from sqlite3 import Connection

import pandas as pd
import pytest
import yaml

from tests.education_sql import MODEL, report_sql, stage_education
from tests.formato_911_helpers import COUNT_FIELDS, FIELDS, STAGED_FIELDS
from tests.formato_911_helpers import report as _report
from tests.sql_helpers import DBT, render_sql, sqlite_database

EDUCATION = DBT / "models/education"
INDICATORS = (
    "enrollment_without_classrooms",
    "conafe_zero_classrooms",
    "classroom_count_missing",
)
LOCATION = {
    "geometry": "geometry",
    "location_status": "text",
    "location_source": "text",
    "location_reason": "text",
    "location_displacement_m": "double precision",
}
SUBLEVELS = {
    "PREESCOLAR": (
        "PREESCOLAR GENERAL",
        "PREESCOLAR INDIGENA",
        "PREESCOLAR CONAFE",
        "PREESCOLAR CENDI",
    ),
    "PRIMARIA": ("PRIMARIA GENERAL", "PRIMARIA INDIGENA", "PRIMARIA CONAFE"),
    "SECUNDARIA": (
        "SECUNDARIA GENERAL",
        "SECUNDARIA TECNICA",
        "SECUNDARIA CONAFE",
        "TELESECUNDARIA",
    ),
}
SHIFTS = ("MATUTINO", "VESPERTINO", "NOCTURNO", "DISCONTINUO", "CONTINUO")


def test_formato_911_contract() -> None:
    models = yaml.safe_load((EDUCATION / "schema.yml").read_text())["models"]
    model = next(m for m in models if m["name"] == "sep_formato_911")
    defaults = yaml.safe_load((DBT / "dbt_project.yml").read_text())["models"][
        "census_processing"
    ]
    assert defaults["+materialized"] == "table"
    assert defaults["+contract"]["enforced"] is True
    assert model["config"]["meta"]["dagster"] == {
        "asset_key": ["education", "formato_911"],
        "group": "education",
    }
    assert model["config"]["pre_hook"] == [
        "{{ lock_sep_publication_inputs() }}",
        "{{ log_formato_911_selection() }}",
        "{{ validate_location_corrections() }}",
        "{{ validate_sep_decisions() }}",
    ]
    assert model["config"]["meta"]["spatial"] is True
    assert "{{ config(indexes=spatial_index()) }}" in MODEL
    key, check = model["constraints"]
    assert key == {
        "type": "primary_key",
        "columns": ["periodo", "clavecct", "nivel", "turno"],
    }
    catalogue = next(m for m in models if m["name"] == "sep_centros_trabajo")
    assert check == catalogue["constraints"][1]
    columns = model["columns"]
    assert len(columns) == len({c["name"] for c in columns}) == 159
    assert Counter(c["data_type"] for c in columns) == {
        "text": 18,
        "integer": 136,
        "boolean": 3,
        "geometry": 1,
        "double precision": 1,
    }
    assert columns[0]["name"] == "cve_loc"
    assert columns[0]["data_type"] == "text"
    assert columns[0]["description"]
    for column, header in zip(columns[1:151], FIELDS[6:], strict=True):
        assert column["name"] == header.lower()
        assert column["data_type"] == ("integer" if header in COUNT_FIELDS else "text")
        assert column["description"].removeprefix(f"{header} — ").strip()
        assert column["description"].startswith(f"{header} — ")
        assert not column.get("constraints")
    for column, name in zip(columns[151:154], INDICATORS, strict=True):
        assert column["name"] == name
        assert column["data_type"] == "boolean"
        assert column["description"]
        expected = [{"type": "not_null"}] if name == "classroom_count_missing" else []
        assert column.get("constraints", []) == expected
    assert {c["name"]: c["data_type"] for c in columns[154:]} == LOCATION
    assert all(c["description"] for c in columns[154:])
    reason = next(c for c in columns if c["name"] == "location_reason")
    for code in (
        "manual_exception",
        "denue_fallback",
        "corroborated_position",
        "campus_agreement",
        "denue_agreement",
        "address_agreement",
        "school_identity",
        "competing_premises",
        "unusable_point",
        "missing_identity",
    ):
        assert code in reason["description"]


def _stage(connection: Connection, reports: list[dict[str, str | int | None]]) -> None:
    stage_education(connection, pd.DataFrame(reports, dtype=object))


def test_formato_911_preserves_each_selected_report() -> None:
    selected = [
        _report(),
        _report(turno="2", n_turno="VESPERTINO", aula_u_t=3, gpos_t=3, insc_t=11),
        _report(
            periodo="I2526",
            subnivel="PRIMARIA CONAFE",
            aula_aexi=0,
            aula_u_t=0,
            gpos_t=1,
            insc_t=7,
        ),
        _report(
            periodo="I2526",
            clavecct="99UNMATCHED",
            subnivel="NUEVO",
            aula_aexi=None,
            aula_u_t=None,
        ),
    ]
    for level, sublevels in SUBLEVELS.items():
        for sublevel in sublevels:
            shift = len(selected) % len(SHIFTS)
            selected.append(
                _report(
                    control="PRIVADO",
                    subcontrol="PARTICULAR",
                    clavecct=f"99TEST{len(selected):04}",
                    nivel=level,
                    subnivel=sublevel,
                    turno=str(shift + 1),
                    n_turno=SHIFTS[shift],
                )
            )
    cendi = next(r for r in selected if r["subnivel"] == "PREESCOLAR CENDI")
    excluded = [
        cendi | {"nivel": "INICIAL", "subnivel": "INICIAL GENERAL"},
        *(
            _report(nivel=level)
            for level in ("GUARDERÍA", "TÉCNICO TERMINAL", "MEDIA SUPERIOR")
        ),
    ]
    sql = report_sql()
    summary = render_sql("{{ formato_911_selection_summary() }}")
    with sqlite_database() as connection:
        _stage(connection, selected + excluded)
        cursor = connection.execute(sql)
        assert [c[0] for c in cursor.description] == [
            *STAGED_FIELDS,
            *INDICATORS,
            *LOCATION,
        ]
        assert Counter(row[: len(STAGED_FIELDS)] for row in cursor) == Counter(
            tuple(row.values()) for row in selected
        )
        review = [row for row in connection.execute(summary) if row[-1] != "selected"]
        assert (
            "I2526",
            "PRIMARIA",
            "NUEVO",
            1,
            "selected (review unfamiliar sublevel)",
        ) in review
        assert {row[1] for row in review if row[-1] == "excluded"} == {
            row["nivel"] for row in excluded
        }
        assert len(review) == len(excluded) + 1


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        ({}, (True, True, False)),
        ({"subnivel": "PRIMARIA GENERAL"}, (True, False, False)),
        ({"gpos_t": 2}, (True, False, False)),
        ({"aula_aexi": 1}, (True, False, False)),
        ({"insc_t": 0}, (False, False, False)),
        ({"aula_u_t": None}, (None, None, True)),
        ({"subnivel": "PRIMARIA GENERAL", "aula_u_t": None}, (None, False, True)),
        ({"insc_t": None, "aula_u_t": 2}, (False, False, False)),
        ({"insc_t": None}, (None, None, False)),
        ({"subnivel": ""}, (True, None, False)),
        ({"gpos_t": None}, (True, None, False)),
        ({"aula_aexi": None}, (True, None, False)),
    ],
)
def test_classroom_indicators(
    fields: dict[str, str | int | None],
    expected: tuple[bool | None, bool | None, bool],
) -> None:
    report = (
        _report(
            subnivel="PRIMARIA CONAFE",
            insc_t=25,
            ins_t=25,
            gpos_t=1,
            aula_aexi=0,
            aula_u_t=0,
        )
        | fields
    )
    sql = report_sql()
    with sqlite_database() as connection:
        _stage(connection, [report])
        assert connection.execute(sql).fetchall() == [
            (
                *report.values(),
                *expected,
                None,
                "unassessed",
                None,
                "missing_entry",
                None,
            )
        ]


def test_enrollment_discrepancies() -> None:
    reports = [
        _report(insc_t=25, ins_t=0, aula_u_t=0),
        _report(turno="2", insc_t=None, ins_t=25, aula_u_t=0),
        _report(turno="3", insc_t=25, ins_t=25),
        _report(turno="4", insc_t=None, ins_t=None),
    ]
    sql = report_sql()
    validation = (
        DBT / "tests/sep_formato_911_enrollment_discrepancies.sql"
    ).read_text()
    config, query = validation.split("}}", 1)
    assert 'severity="warn"' in config
    with sqlite_database() as connection:
        _stage(connection, reports)
        connection.execute("create table sep_formato_911 as " + sql)
        assert connection.execute(render_sql(query) + " order by turno").fetchall() == [
            ("I2425", "99TEST0001", "PRIMARIA", "1", 25, 0),
            ("I2425", "99TEST0001", "PRIMARIA", "2", None, 25),
        ]
        assert connection.execute("""
            select enrollment_without_classrooms from sep_formato_911 order by turno
        """).fetchall() == [(True,), (None,), (False,), (False,)]
