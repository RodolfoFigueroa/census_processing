from collections import Counter

import pandas as pd
import yaml

from tests.formato_911_helpers import COUNT_FIELDS, FIELDS
from tests.sql_helpers import DBT, render_sql, sqlite_database

EDUCATION = DBT / "models/education"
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
    assert model["config"]["pre_hook"] == "{{ log_formato_911_selection() }}"
    assert model["constraints"] == [
        {"type": "primary_key", "columns": ["periodo", "clavecct", "nivel", "turno"]}
    ]
    columns = model["columns"]
    assert len({c["name"] for c in columns}) == 156
    assert Counter(c["data_type"] for c in columns) == {"text": 20, "integer": 136}
    for column, header in zip(columns, FIELDS, strict=True):
        assert column["name"] == header.lower()
        assert column["data_type"] == ("integer" if header in COUNT_FIELDS else "text")
        assert column["description"].removeprefix(f"{header} — ").strip()
        assert column["description"].startswith(f"{header} — ")
        assert not column.get("constraints")


def _report(**fields: str | int | None) -> dict[str, str | int | None]:
    # Distinguish every source field, including INSC_T and INS_T.
    base: dict[str, str | int | None] = {
        name.lower(): i if name in COUNT_FIELDS else name
        for i, name in enumerate(FIELDS)
    }
    base.update(
        periodo="I2425",
        clavecct="99TEST0001",
        entidad="99",
        municipio="999",
        localidad="0001",
        nivel="PRIMARIA",
        subnivel="PRIMARIA GENERAL",
        control="PÚBLICO",
        subcontrol="FEDERAL",
        turno="1",
        n_turno="MATUTINO",
        aula_aexi=6,
        aula_u_t=6,
        gpos_t=6,
        insc_t=53,
    )
    return base | fields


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
    sql = render_sql((EDUCATION / "sep_formato_911.sql").read_text())
    summary = render_sql("{{ formato_911_selection_summary() }}")
    with sqlite_database() as connection:
        # Only this staging source exists. No catalogue or census match is available.
        pd.DataFrame(selected + excluded, dtype=object).to_sql(
            "reports", connection, index=False
        )
        connection.execute("attach database ':memory:' as staging")
        connection.execute(
            "create table staging.sep_formato_911_prepared as select * from reports"
        )
        cursor = connection.execute(sql)
        assert [c[0] for c in cursor.description] == [name.lower() for name in FIELDS]
        assert Counter(cursor) == Counter(tuple(row.values()) for row in selected)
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
