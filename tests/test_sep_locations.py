"""Build the report model offline with staged decisions and the real dbt hooks."""

from collections import Counter
from sqlite3 import Connection, OperationalError
from types import SimpleNamespace

import pandas as pd
import pytest
import shapely
import yaml
from shapely import Point, box

from tests.education_sql import (
    Location,
    replace_corrections,
    report_sql,
    stage_decision,
    stage_education,
)
from tests.formato_911_helpers import STAGED_FIELDS, report
from tests.sql_helpers import DBT, render_sql, sqlite_database, sqlite_sql

EDUCATION = DBT / "models/education"
REPORT = report(
    cve_loc="080370643",
    clavecct="08TEST0001",
    turno="01",
    n_cct="José Martí",
    domicilio="Calle Norte 1",
)
PAIRED = Point(10, 10).wkb
ALTERNATE = Point(13, 14).wkb
IMIP = "imip_2025-2026/Primarias_2025-2026/71"
DENUE = "denue_2024_11/8594944"
UNRESOLVED: Location = (None, "unresolved", None, "missing_identity", None)
RETAINED: Location = (PAIRED, "retained", "sep_2024", "school_identity", 0)
REVIEW = {
    "periodo": "I2425",
    "clavecct": "08TEST0001",
    "nivel": "PRIMARIA",
    "turno": "02",
    "expected_name": "José Martí",
    "expected_address": "Calle Norte 1",
    "evidence_source": "visit",
    "justification": "Confirmed entrance",
    "boundary_explanation": None,
    "geometry": ALTERNATE,
}
# Replace only the input digest query (PostgreSQL composite records and PostGIS).
# This fixture has one paired CCT. The actual pre-hook compares the table comment.
IDENTITY = """
    select hex(geometry) ||
        coalesce((select justification from staging.location_corrections_prepared), '')
        as input_identity
    from staging.sep_centros_trabajo_prepared where catalogue_year = 2024
"""


def _refresh_comment(db: Connection) -> None:
    identity = db.execute(IDENTITY).fetchone()[0]
    db.create_function("obj_description", 2, lambda *_: identity)
    db.create_function("to_regclass", 1, lambda relation: relation)


def _build(db: Connection) -> None:
    models = yaml.safe_load((EDUCATION / "schema.yml").read_text())["models"]
    config = next(m["config"] for m in models if m["name"] == "sep_formato_911")
    digest = render_sql("{{ sep_reconciliation_identity() }}")

    def run_query(query: str) -> SimpleNamespace:
        query = " ".join(query.split()).replace(digest, IDENTITY)
        return SimpleNamespace(rows=db.execute(sqlite_sql(query)).fetchall())

    for hook in config["pre_hook"]:
        sql = render_sql(
            hook, execute=True, run_query=run_query, log=lambda *_args, **_kwargs: None
        )
        if sql:
            # SQLite has no LOCK TABLE. Require the staging relation to exist.
            assert sql.startswith(
                'lock table "staging"."sep_location_decisions_prepared"'
            )
            db.execute("select * from staging.sep_location_decisions_prepared limit 0")
    db.execute("create table sep_formato_911 as " + report_sql())


def _entries() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"catalogue_year": year, "cv_cct": REPORT["clavecct"], "geometry": point}
            for year, point in [(2024, PAIRED), (2025, ALTERNATE)]
        ]
    )


def test_publish_only_decisions_and_preserve_the_national_inventory() -> None:
    cases: list[tuple[dict[str, str | int | None], Location]] = [
        (REPORT, RETAINED),
        (
            REPORT | {"turno": "02"},
            (ALTERNATE, "corrected", "manual_visit", "manual_exception", 5),
        ),
        (
            REPORT | {"periodo": "I2526"},
            (PAIRED, "corrected", "sep_2024", "campus_agreement", 5),
        ),
        (
            REPORT | {"nivel": "SECUNDARIA"},
            (Point(-2, 10).wkb, "corrected", IMIP, "denue_agreement", 12),
        ),
        (
            REPORT | {"clavecct": "08XYZ0002Z"},
            (Point(-5, 10).wkb, "corrected", DENUE, "denue_fallback", None),
        ),
        (
            REPORT | {"turno": "03"},
            (None, "unresolved", None, "competing_premises", None),
        ),
        (REPORT | {"turno": "04"}, (None, "unresolved", None, "unusable_point", None)),
        (
            REPORT
            | {
                "clavecct": "08XYZ0003Z",
                "subnivel": "PRIMARIA CONAFE",
                "aula_u_t": 0,
                "aula_aexi": 0,
                "gpos_t": 1,
                "insc_t": 23,
            },
            UNRESOLVED,
        ),
    ]
    outside: list[tuple[dict[str, str | int | None], Location]] = [
        (
            REPORT | {"cve_loc": "990370001", "turno": "05"},
            (PAIRED, "unassessed", "sep_2024", "outside_assessment_scope", 0),
        ),
        (
            REPORT | {"cve_loc": "080280001", "periodo": "I2526", "turno": "06"},
            (ALTERNATE, "unassessed", "sep_2025", "outside_assessment_scope", 0),
        ),
        (
            REPORT | {"periodo": "I2627"},
            (None, "unassessed", None, "missing_entry", None),
        ),
    ]
    inventory = cases + outside
    with sqlite_database() as db:
        stage_education(
            db, pd.DataFrame([row for row, _ in inventory], dtype=object), _entries()
        )
        replace_corrections(db, pd.DataFrame([REVIEW]))
        for row, decision in reversed(cases):
            stage_decision(db, row, decision)
        _refresh_comment(db)
        _build(db)
        rows = db.execute("select * from sep_formato_911").fetchall()
        assert Counter(
            (row[: len(STAGED_FIELDS)], row[-5:]) for row in rows
        ) == Counter((tuple(row.values()), location) for row, location in inventory)
        assert db.execute(
            "select insc_t, aula_u_t, enrollment_without_classrooms, "
            "classroom_count_missing from sep_formato_911 where conafe_zero_classrooms"
        ).fetchall() == [(23, 0, True, False)]
        model = (EDUCATION / "sep_centros_trabajo.sql").read_text()
        published = db.execute(render_sql(model.split("}}", 1)[1]))
        assert Counter(published) == Counter(
            db.execute("select * from staging.sep_centros_trabajo_prepared")
        )


@pytest.mark.parametrize(
    ("change", "issue"),
    [
        ("drop table staging.sep_location_decisions_prepared", "no such table"),
        ("delete from staging.sep_location_decisions_prepared", "missing decision"),
        (
            (
                "insert into staging.sep_location_decisions_prepared "
                "select * from staging.sep_location_decisions_prepared"
            ),
            "duplicate decision",
        ),
        (
            "update staging.sep_formato_911_prepared set cve_loc='080280001'",
            "unexpected decision",
        ),
        (
            "update staging.sep_location_decisions_prepared set turno = '1'",
            "missing decision",
        ),
    ],
)
def test_reject_incomplete_handoff(change: str, issue: str) -> None:
    with sqlite_database() as db:
        stage_education(db, pd.DataFrame([REPORT]), _entries())
        stage_decision(db, REPORT, UNRESOLVED)
        db.execute(change)
        _refresh_comment(db)
        with pytest.raises((ValueError, OperationalError), match=issue):
            _build(db)
        assert not db.execute(
            "select * from sqlite_master where name='sep_formato_911'"
        ).fetchall()


@pytest.mark.parametrize(
    "decision",
    [
        (None, "unresolved", None, None, None),
        (None, "unresolved", None, "school_identity", None),
        (None, "unresolved", IMIP, "unusable_point", None),
        (None, "unresolved", None, "unusable_point", 0),
        (PAIRED, "unresolved", None, "unusable_point", None),
        (PAIRED, "unassessed", "sep_2024", "school_identity", 0),
        (PAIRED, "retained", None, "school_identity", 0),
        (PAIRED, "retained", IMIP, "school_identity", 0),
        (PAIRED, "retained", "sep_2024", "school_identity", 1),
        (PAIRED, "retained", "sep_2024", None, 0),
        (None, "corrected", IMIP, "denue_agreement", None),
        (ALTERNATE, "corrected", "sep_2025", "address_agreement", None),
        (PAIRED, "corrected", "sep_2025", "address_agreement", 0),
        (PAIRED, "corrected", "manual_visit", "manual_exception", 0),
        (PAIRED, "corrected", DENUE, "denue_agreement", 0),
        (PAIRED, "corrected", IMIP, "denue_fallback", 0),
        (PAIRED, "corrected", "imip_2025", "school_identity", 0),
        (PAIRED, "corrected", IMIP, "school_identity", -1),
        (Point().wkb, "corrected", IMIP, "school_identity", 0),
        (box(1, 2, 3, 4).wkb, "corrected", IMIP, "school_identity", 0),
        (
            shapely.to_wkb(shapely.set_srid(Point(10, 10), 4326), include_srid=True),
            "corrected",
            IMIP,
            "school_identity",
            0,
        ),
    ],
)
def test_reject_invalid_fields(decision: Location) -> None:
    with sqlite_database() as db:
        stage_education(db, pd.DataFrame([REPORT]), _entries())
        stage_decision(db, REPORT, decision)
        _refresh_comment(db)
        with pytest.raises(ValueError, match="Invalid Formato 911 decisions"):
            _build(db)


@pytest.mark.parametrize("evidence", ["coordinates", "corrections"])
def test_same_keys_require_current_inputs(evidence: str) -> None:
    with sqlite_database() as db:
        row = REPORT | {"turno": "02"}
        stage_education(db, pd.DataFrame([row]), _entries())
        replace_corrections(db, pd.DataFrame([REVIEW]))
        stage_decision(
            db, row, (ALTERNATE, "corrected", "manual_visit", "manual_exception", 5)
        )
        _refresh_comment(db)
        if evidence == "coordinates":
            # Same displacement, different paired point.
            db.execute(
                "update staging.sep_centros_trabajo_prepared "
                "set geometry=? where catalogue_year=2024",
                (Point(16, 18).wkb,),
            )
        else:
            db.execute(
                "update staging.location_corrections_prepared "
                "set justification='New evidence'"
            )
        with pytest.raises(ValueError, match="Stale Formato 911"):
            _build(db)
        _refresh_comment(db)
        _build(db)
        assert db.execute("select location_reason from sep_formato_911").fetchall() == [
            ("manual_exception",)
        ]
