from collections import Counter

import pandas as pd
import yaml

from tests.centros_trabajo_helpers import FIELDS, HEADERS
from tests.sql_helpers import DBT, render_sql, sqlite_database

EDUCATION = DBT / "models/education"
MODEL = (EDUCATION / "sep_centros_trabajo.sql").read_text()


def test_catalogue_contract_and_spatial_index() -> None:
    models = yaml.safe_load((EDUCATION / "schema.yml").read_text())["models"]
    model = next(m for m in models if m["name"] == "sep_centros_trabajo")
    assert model["config"]["meta"] == {
        "dagster": {
            "asset_key": ["education", "centros_trabajo"],
            "group": "education",
        },
        "spatial": True,
    }
    assert model["config"]["post_hook"] == "{{ log_centros_trabajo_exclusions() }}"
    assert "WGS 84" in model["description"]
    assert len(model["columns"]) == 81
    assert {"latitud", "longitud"}.isdisjoint(FIELDS)
    assert {"c_administrativa", "cv_administrativa", "cve_ent"}.isdisjoint(FIELDS)
    assert {c["name"]: c["data_type"] for c in model["columns"]} == {
        **dict.fromkeys(FIELDS, "text"),
        "catalogue_year": "integer",
        "geometry": "geometry",
    }
    for column in model["columns"]:
        assert column["description"]
        assert not column.get("constraints")
    key, check = model["constraints"]
    assert key == {"type": "primary_key", "columns": ["catalogue_year", "cv_cct"]}
    assert check["type"] == "check"
    assert " ".join(check["expression"].split()) == (
        "geometry is null or ( ST_GeometryType(geometry) = 'ST_Point' "
        "and not ST_IsEmpty(geometry) and ST_SRID(geometry) = 6372 )"
    )
    assert "{{ config(indexes=spatial_index()) }}" in MODEL
    index = (DBT / "macros/spatial_index.sql").read_text()
    assert '"columns": [geometry_column]' in index
    assert 'geometry_column="geometry"' in index
    assert '"type": "gist"' in index


def _entry(year: int, key: str, level: str) -> dict[str, str | int | None]:
    published = HEADERS[year].values()
    row: dict[str, str | int | None] = {
        name: name if name in published else None for name in FIELDS
    }
    row.update(
        catalogue_year=year,
        cv_cct=key,
        tiponivelsub_c_servicion2=level,
        c_estatus="INACTIVO" if year == 2024 else None,
        c_turno_1="NOCTURNO",
        inmueble_c_vialidad_principal=f"Calle {year}",
        geometry="shared point",
    )
    return row


def test_catalogue_preserves_entries_once_per_paired_edition() -> None:
    selected = [
        _entry(2024, "SHIFTS", "PRIMARIA"),
        _entry(2024, "CENDI", "INICIAL"),
        _entry(2025, "OTHER", "INICIAL"),
        _entry(2024, "MOVED", "PREESCOLAR") | {"geometry": None},
        _entry(2025, "MOVED", "PRIMARIA"),
        _entry(2024, "DIRECTORY", "SECUNDARIA"),
    ]
    excluded = [
        _entry(2025, "CENDI", "INICIAL"),
        _entry(2024, "OTHER", "INICIAL"),
        _entry(2025, "OTHER ", "INICIAL"),
        _entry(2025, "UNMATCHED", "OFICINA"),
    ]
    # SQLite exercises the selection only. PostGIS requirements are checked above.
    sql = render_sql(MODEL.split("}}", 1)[1])
    summary = render_sql('{{ centros_trabajo_exclusions(ref("sep_centros_trabajo")) }}')
    with sqlite_database() as connection:
        pd.DataFrame(selected + excluded, dtype=object).to_sql(
            "entries", connection, index=False
        )
        connection.executescript("""
            attach database ':memory:' as staging;
            create table staging.sep_centros_trabajo_prepared as select * from entries;
            create table sep_formato_911(periodo, clavecct, subnivel, n_turno);
            insert into sep_formato_911 values
                ('I2425', 'SHIFTS', 'PRIMARIA GENERAL', 'MATUTINO'),
                ('I2425', 'SHIFTS', 'PRIMARIA GENERAL', 'VESPERTINO'),
                ('I2425', 'CENDI', 'PREESCOLAR CENDI', 'MATUTINO'),
                ('I2526', 'OTHER', 'PREESCOLAR CENDI', 'MATUTINO'),
                ('I2526', 'OTHER', 'PREESCOLAR CENDI', 'VESPERTINO');
        """)
        connection.execute("create table sep_centros_trabajo as " + sql)
        result = connection.execute("select * from sep_centros_trabajo")
        assert [c[0] for c in result.description] == [
            *FIELDS,
            "catalogue_year",
            "geometry",
        ]
        assert Counter(result) == Counter(tuple(row.values()) for row in selected)
        assert connection.execute(summary).fetchall() == [(2024, 1), (2025, 3)]
