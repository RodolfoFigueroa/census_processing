from pathlib import Path
from typing import get_args

import pytest
import yaml

import dagster as dg
from census_processing.ingestion.builder import build_assets
from census_processing.ingestion.census import READERS as CENSUS_READERS
from census_processing.ingestion.scince import READERS as SCINCE_READERS
from census_processing.input_manifest import load_manifest
from tests.sql_helpers import DBT, render_sql, sqlite_database


@pytest.mark.parametrize("year", [2010, 2020])
@pytest.mark.parametrize(
    ("level", "width"),
    [("ent", 2), ("mun", 5), ("loc", 9), ("ageb", 13), ("mza", 16)],
)
def test_census_geographic_constraints(year: int, level: str, width: int) -> None:
    path = DBT / "models" / "census" / str(year) / f"census_{year}.yml"
    models = {
        model["name"]: model for model in yaml.safe_load(path.read_text())["models"]
    }
    constraints = models[f"census_{year}_{level}"]["constraints"]
    assert {"type": "primary_key", "columns": ["cvegeo"]} in constraints
    assert {
        "type": "foreign_key",
        "columns": ["cvegeo"],
        "to": f'ref("geo_unit_{year}_{level}")',
        "to_columns": ["cvegeo"],
    } in constraints
    assert {
        "type": "check",
        "expression": f"char_length(cvegeo) = {width}",
    } in constraints


@pytest.mark.parametrize("year", [2010, 2020])
def test_models_render_and_ingestion_dependencies_match_sources(
    year: int, tmp_path: Path
) -> None:
    for family in ("census", "scince", "geo_unit"):
        models = list((DBT / "models" / family / str(year)).rglob("*.sql"))
        assert models, (family, year)
        for path in models:
            assert render_sql(path.read_text()), path

    manifest = load_manifest()
    for family, readers in (("census", CENSUS_READERS), ("scince", SCINCE_READERS)):
        files = [
            file
            for file in manifest
            if file.reader == family and file.edition == str(year)
        ]
        definitions = [
            asset
            for asset in build_assets(files, readers, project_root=tmp_path)
            if asset.key.path[0] == "ingest"
        ]
        source = yaml.safe_load((DBT / "models" / family / "sources.yml").read_text())[
            "sources"
        ][0]
        tables = {
            table["name"]: table
            for table in source["tables"]
            if table["name"].startswith(f"{family}_{year}")
        }
        assert tables
        assert {
            asset.metadata_by_key[asset.key]["table"] for asset in definitions
        } == tables.keys()
        for asset in definitions:
            key = asset.key
            metadata = asset.metadata_by_key[key]
            table = tables[metadata["table"]]
            assert source["schema"] == metadata["schema"]
            dagster = table["config"]["meta"]["dagster"]
            assert dg.AssetKey(dagster["asset_key"]) == key
            assert dagster["group"] == asset.group_names_by_key[key]
            upstream = dg.AssetKey(["collection", family, str(year)])
            assert get_args(
                asset.op.input_def_named("paths").dagster_type.typing_type
            ) == (str, Path)
            assert asset.asset_deps[key] == {upstream}
            assert asset.keys_by_input_name == {"paths": upstream}


@pytest.mark.parametrize("source", ["census", "scince"])
def test_postgres_numeric_conversions_guard_fractional_counts(source: str) -> None:
    # SQLite does not reproduce PostgreSQL numeric-to-integer casting semantics.
    sql = render_sql("{{ " + source + "_typed_value('value', 'int') }}")
    assert sql.index("trunc(") < sql.index("::integer")
    assert "::numeric::integer" in sql
    assert (
        f"Non-integral {source.upper() if source == 'scince' else source} count" in sql
    )
    assert "::double precision" in render_sql(
        "{{ " + source + "_typed_value('value', 'float') }}"
    )
    with pytest.raises(ValueError, match="Unsupported"):
        render_sql("{{ " + source + "_typed_value('value', 'boolean') }}")


def test_census_missing_markers_preserve_zero_and_names() -> None:
    # Text inputs need no cast in SQLite; the CASE/null policy runs unchanged.
    query = render_sql(
        "select {{ census_typed_value('value', 'text') }} from inputs"
    ).replace("::text", "")
    with sqlite_database() as connection:
        connection.execute("create table inputs (value text)")
        connection.executemany(
            "insert into inputs values (?)",
            [(value,) for value in ("*", "N/D", "N/A", "0", "México")],
        )
        result = connection.execute(query).fetchall()
    assert result == [(None,), (None,), (None,), ("0",), ("México",)]


@pytest.mark.parametrize(
    ("target", "custom", "expected"),
    [
        ("public", "none", "public"),
        ("alice", "none", "alice"),
        ("alice", "' staging '", "staging"),
    ],
)
def test_schema_generation(target: str, custom: str, expected: str) -> None:
    assert (
        render_sql("{{ generate_schema_name(" + custom + ", none) }}", target)
        == expected
    )
