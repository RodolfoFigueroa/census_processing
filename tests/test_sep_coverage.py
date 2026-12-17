from sqlite3 import Connection, Row
from types import SimpleNamespace
from unittest.mock import patch

import agate
import pandas as pd
import yaml
from shapely.geometry import Point

from tests.education_sql import stage_education
from tests.formato_911_helpers import report
from tests.sql_helpers import (
    DBT,
    CompilerErrors,
    render_sql,
    sqlite_database,
    sqlite_sql,
)

COVERAGE = "{{ sep_coverage('sep_formato_911') }}"
DETAILS = "{{ sep_location_details('sep_formato_911') }}"
Fields = dict[str, str | int | float | bytes | None]


def _row(**fields: str | float | bytes | None) -> Fields:
    return (
        report(cve_loc="080370001")
        | {
            "geometry": None,
            "location_status": "unresolved",
            "location_reason": "missing_identity",
            "location_source": None,
            "location_displacement_m": None,
        }
        | fields
    )


def _publish(db: Connection, rows: list[Fields]) -> None:
    # Supply location outcomes directly and compute both classroom flags in dbt.
    stage_education(db, pd.DataFrame(rows, dtype=object))
    db.execute(
        "create table sep_formato_911 as " + render_sql("{{ sep_classroom_reports() }}")
    )
    db.row_factory = Row


def test_independent_coverage_and_partial_shifts() -> None:
    rows = [
        _row(location_status="retained", insc_t=30, ins_t=50, aula_u_t=2),
        _row(clavecct="B", location_status="corrected", insc_t=None, aula_u_t=1),
        _row(turno="2", insc_t=10, aula_u_t=None),
        _row(clavecct="C", location_status="unassessed"),
        _row(clavecct="D", cve_loc="080280001"),
        _row(clavecct="E", cve_loc="020370001"),
        _row(clavecct="F", periodo="I2324"),
    ]
    with sqlite_database() as db:
        _publish(db, rows)
        cycle, group = db.execute(render_sql(COVERAGE))
    assert cycle[:5] == ("I2425", "cycle", None, None, None)
    assert group[:5] == ("I2425", "group", "PRIMARIA", "PÚBLICO", "0001")
    assert cycle[5:] == group[5:]
    assert dict(cycle) == {
        "periodo": "I2425",
        "scope": "cycle",
        "nivel": None,
        "control": None,
        "localidad": None,
        "retained": 1,
        "corrected": 1,
        "unresolved": 1,
        "ccts": 2,
        "partial_ccts": 1,
        "partial_codes": "99TEST0001",
        "resolved_reports": 2,
        "reports": 3,
        "reports_pct": 66.67,
        "resolved_insc_t": 30,
        "insc_t": 40,
        "insc_t_pct": 75,
        "missing_insc_t": 1,
        "resolved_aula_u_t": 3,
        "aula_u_t": 3,
        "aula_u_t_pct": 100,
        "missing_aula_u_t": 1,
        "conafe_reports": 0,
        "conafe_pupils": 0,
    }


def test_cycle_totals_recount_ccts_and_separate_groups() -> None:
    rows = [
        _row(),
        _row(nivel="SECUNDARIA", location_status="corrected"),
        _row(clavecct="B", control="PRIVADO"),
        _row(clavecct="C", cve_loc="080370002", insc_t=-1, aula_u_t=None),
        _row(periodo="I2526", insc_t=None, aula_u_t=0),
    ]
    with sqlite_database() as db:
        _publish(db, rows)
        cycle, *groups, following, single = db.execute(render_sql(COVERAGE))
    assert (cycle["ccts"], cycle["partial_ccts"], cycle["reports"]) == (3, 1, 4)
    assert len(groups) == 4
    assert all(g["reports"] == 1 and g["partial_ccts"] == 0 for g in groups)
    for row in [cycle, *groups, following, single]:
        assert row["retained"] + row["corrected"] + row["unresolved"] == row["reports"]
    rural = next(g for g in groups if g["localidad"] == "0002")
    assert rural["insc_t_pct"] is None
    assert rural["missing_aula_u_t"] == 1
    assert following["periodo"] == "I2526"
    assert following["partial_ccts"] == 0
    assert single["missing_insc_t"] == 1
    assert single["insc_t_pct"] is None
    assert single["missing_aula_u_t"] == 0
    assert single["aula_u_t_pct"] is None


def test_correction_attribution_and_displacement() -> None:
    imip = "imip_2025-2026"
    rows = [
        _row(
            clavecct=str(i),
            location_status="corrected",
            location_reason=reason,
            location_source=f"{imip}/layer_{i}/{i}",
            location_displacement_m=distance,
        )
        for i, (reason, distance) in enumerate(
            [
                ("school_identity", None),
                ("address_agreement", 2.5),
                ("denue_agreement", 0),
                ("corroborated_position", None),
            ],
            1,
        )
    ]
    rows += [
        _row(
            clavecct="A",
            location_status="corrected",
            location_reason="manual_exception",
            location_source="manual_denue",
        ),
        _row(
            clavecct="B",
            location_status="corrected",
            location_reason="address_agreement",
            location_source="sep_2025",
        ),
        _row(clavecct="C", location_reason="competing_premises"),
        _row(
            clavecct="D",
            location_status="retained",
            location_reason="address_agreement",
        ),
        *(
            _row(
                clavecct=f"E{i}",
                location_status="corrected",
                location_reason="denue_fallback",
                location_source=f"denue_{edition}/{i}",
            )
            for i, edition in enumerate(["2024_11", "2024_11", "2025_05"])
        ),
    ]
    with sqlite_database() as db:
        _publish(db, rows)
        results = db.execute(render_sql(DETAILS)).fetchall()
        reasons = db.execute(
            render_sql("{{ sep_decision_reasons('sep_formato_911') }}")
        ).fetchall()
        messages = _run_hook(db)
        assert any(
            "location_status=retained location_reason=address_agreement reports=1"
            in line
            for line in messages
        )
    for scope in ("cycle", "group"):
        assert {
            r["source_or_reason"]: r["reports"] for r in results if r["scope"] == scope
        } == {
            imip: 4,
            "manual_denue": 1,
            "sep_2025": 1,
            "competing_premises": 1,
            "denue_2024_11": 2,
            "denue_2025_05": 1,
        }
        assert sum(r["reports"] for r in reasons if r["scope"] == scope) == len(rows)
    summary = next(r for r in results if r["source_or_reason"] == imip)
    assert (summary["measured"], summary["mean_m"], summary["max_m"]) == (2, 1.25, 2.5)


def _run_hook(db: Connection) -> list[str]:
    models = yaml.safe_load((DBT / "models/education/schema.yml").read_text())["models"]
    hooks = {m["name"]: m["config"] for m in models}
    reports = hooks["sep_formato_911"]
    assert "{{ log_formato_911_selection() }}" in reports["pre_hook"]
    assert (
        hooks["sep_centros_trabajo"]["post_hook"]
        == "{{ log_centros_trabajo_exclusions() }}"
    )
    hook = reports["post_hook"]
    assert render_sql(hook, execute=False) == ""
    messages: list[str] = []

    def log(message: str, *, info: bool) -> None:
        assert info
        messages.append(message)

    def run_query(sql: str) -> SimpleNamespace:
        return SimpleNamespace(
            rows=[agate.Row(r, r.keys()) for r in db.execute(sqlite_sql(sql))]
        )

    assert (
        render_sql(
            hook, execute=True, this="sep_formato_911", run_query=run_query, log=log
        )
        == ""
    )
    return messages


def test_post_hook_warns_only_for_selected_outside_imip_and_denue_points() -> None:
    outside = Point(-1, 50).wkb
    selected = _row(
        location_status="corrected",
        location_reason="school_identity",
        location_source="imip_2025-2026/Primarias_2025-2026/71",
        geometry=outside,
    )
    rows = [
        selected,
        selected
        | {"periodo": "I2526", "turno": "2", "location_reason": "address_agreement"},
        selected
        | {
            "periodo": "I2526",
            "turno": "3",
            "location_reason": "denue_agreement",
        },
        selected
        | {
            "periodo": "I2526",
            "turno": "4",
            "location_reason": "corroborated_position",
        },
        selected
        | {
            "clavecct": "SEP",
            "location_reason": "address_agreement",
            "location_source": "sep_2025",
        },
        selected | {"clavecct": "INSIDE", "geometry": Point(50, 50).wkb},
        selected | {"clavecct": "EDGE", "geometry": Point(0, 50).wkb},
        selected
        | {
            "clavecct": "MANUAL",
            "location_reason": "manual_exception",
            "location_source": "manual_denue",
        },
        _row(clavecct="REJECTED", location_reason="competing_premises"),
        selected
        | {
            "turno": "5",
            "location_source": "denue_2024_11/43",
            "location_reason": "denue_fallback",
        },
        selected
        | {
            "turno": "6",
            "location_source": "denue_2025_05/97",
            "location_reason": "denue_fallback",
            "geometry": Point(50, 50).wkb,
        },
    ]
    with (
        sqlite_database() as db,
        patch.object(CompilerErrors, "warn", create=True) as warn,
    ):
        _publish(db, rows)
        _run_hook(db)
    assert [call.args[0] for call in warn.call_args_list] == [
        f"Formato 911 selected {supplier} point outside Juárez (08037) "
        f"periodo={period} clavecct=99TEST0001 nivel=PRIMARIA turno={shift}"
        for period, shift, supplier in [
            ("I2425", "1", "IMIP"),
            ("I2425", "5", "DENUE"),
            ("I2526", "2", "IMIP"),
            ("I2526", "3", "IMIP"),
            ("I2526", "4", "IMIP"),
        ]
    ]


def test_reviewed_boundary_warnings_require_a_specific_observation() -> None:
    sources = [
        "manual_denue_2024_11/42",
        "manual_denue_2025_05/42",
        "manual_imip_2025-2026/Primarias_2025-2026/7",
        "manual_denue",
        "manual_denue_2024_11/unknown",
        "manual_imip_2025-2026/7",
        "manual_visit",
    ]
    rows = [
        _row(
            turno=str(shift),
            location_status="corrected",
            location_reason="manual_exception",
            location_source=source,
            geometry=Point(-1, 50).wkb,
        )
        for shift, source in enumerate(sources, 1)
    ]
    rows.append(rows[0] | {"turno": "8", "geometry": Point(50, 50).wkb})
    with (
        sqlite_database() as db,
        patch.object(CompilerErrors, "warn", create=True) as warn,
    ):
        _publish(db, rows)
        _run_hook(db)
    assert [call.args[0] for call in warn.call_args_list] == [
        f"Formato 911 selected reviewed {supplier} ({sources[shift - 1]}) "
        f"point outside Juárez (08037) periodo=I2425 clavecct=99TEST0001 "
        f"nivel=PRIMARIA turno={shift}"
        for shift, supplier in enumerate(["DENUE", "DENUE", "IMIP"], 1)
    ]


def test_post_hook_logs_zero_coverage_and_conafe_once() -> None:
    with sqlite_database() as db:
        _publish(
            db,
            [
                _row(
                    subnivel="PRIMARIA CONAFE",
                    insc_t=29,
                    ins_t=98,
                    aula_u_t=0,
                    aula_aexi=0,
                    gpos_t=1,
                )
            ],
        )
        flags = db.execute("""
            select enrollment_without_classrooms, conafe_zero_classrooms
            from sep_formato_911
        """).fetchone()
        assert tuple(flags) == (True, True)

        messages = _run_hook(db)

    total, group, issue, local_issue, reason, local_reason = messages
    assert (
        "location_status=unresolved location_reason=missing_identity reports=1"
        in reason
    )
    assert "scope=group" in local_reason
    assert total.startswith("Formato 911 Juárez coverage periodo=I2425 scope=cycle")
    assert "resolved_reports=0 reports=1 reports_pct=0" in total
    assert "resolved_insc_t=0 insc_t=29 insc_t_pct=0" in total
    assert (
        "resolved_aula_u_t=0 aula_u_t=0 aula_u_t_pct=null missing_aula_u_t=0" in total
    )
    assert "conafe_reports=1 conafe_pupils=29" in total
    assert "nivel=PRIMARIA control=PÚBLICO localidad=0001" in group
    assert (
        "location_status=unresolved source_or_reason=missing_identity reports=1"
        in issue
    )
    assert "scope=group" in local_issue
