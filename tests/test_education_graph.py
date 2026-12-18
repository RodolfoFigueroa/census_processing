import json
import shutil
from graphlib import TopologicalSorter
from pathlib import Path
from unittest.mock import patch

import pytest
from dagster_azure.blob import AzureBlobStorageResource
from dagster_dbt import DbtProjectComponent

import dagster as dg
from census_processing import definitions as project
from census_processing.defs.assets.income.income import income
from census_processing.ingestion.builder import input_key
from census_processing.input_manifest import load_manifest


def _load_offline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dg.Definitions:
    root = Path(project.__file__).parents[1]
    shutil.copy(root / "pyproject.toml", tmp_path)
    shutil.copytree(root / "config", tmp_path / "config")
    shutil.copytree(
        root / "dbt",
        tmp_path / "dbt",
        ignore=shutil.ignore_patterns("target", "logs", "dbt_packages"),
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        project, "__file__", str(tmp_path / "census_processing/definitions.py")
    )
    monkeypatch.delenv("INPUT_BACKEND", raising=False)
    monkeypatch.setenv("AZURE_STORAGE_ACCOUNT_URL", "https://offline.invalid")
    monkeypatch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    for name in ("HOST", "CENSUS_DB", "CENSUS_USER", "CENSUS_PASSWORD"):
        monkeypatch.setenv("POSTGRES_" + name, "offline")
    monkeypatch.setenv("POSTGRES_PORT", "5432")

    # Parse this checkout even if a developer has never run Dagster locally.
    def fresh_graph(
        component: DbtProjectComponent, context: dg.ComponentLoadContext
    ) -> dg.Definitions:
        state = tmp_path / "state"
        if not state.exists():
            component.write_state_to_path(state)
        return component.build_defs_from_state(context, state)

    monkeypatch.setattr(DbtProjectComponent, "build_defs", fresh_graph)
    with (
        patch.object(
            AzureBlobStorageResource, "get_client", side_effect=AssertionError
        ),
        patch("psycopg.connect", side_effect=AssertionError),
        patch("psycopg2.connect", side_effect=AssertionError),
    ):
        definitions = project.defs()
        dg.Definitions.validate_loadable(definitions)
        assert "azure_blob_storage" in (definitions.resources or {})
        monkeypatch.setenv("INPUT_BACKEND", "local")
        monkeypatch.delenv("AZURE_STORAGE_ACCOUNT_URL")
        local = project.defs()
        dg.Definitions.validate_loadable(local)
        assert "azure_blob_storage" not in (local.resources or {})
        assert _edges(local) == _edges(definitions)
        assert not (tmp_path / "data/input").exists()
        files = load_manifest(tmp_path / "config/inputs.toml")
        for item in files:
            path = tmp_path / item.destination
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
        (tmp_path / "data/input/extra.zip").touch()
        monkeypatch.setenv("INPUT_BACKEND", "azure")
        monkeypatch.setenv("AZURE_STORAGE_ACCOUNT_URL", "https://offline.invalid")
        populated = project.defs()
        dg.Definitions.validate_loadable(populated)
        assert _edges(definitions) == _edges(populated)

        manifest = tmp_path / "config/inputs.toml"
        manifest.write_text(
            manifest.read_text().replace(
                "[datasets.denue.editions.2025_05]",
                "[datasets.denue.editions.2025_05]\nactive = false",
            )
        )
        with pytest.raises(ValueError, match=r"inputs.toml: .*staging/denue/2025_05"):
            project.defs()
    return definitions


def test_invalid_input_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INPUT_BACKEND", "locla")
    with pytest.raises(ValueError, match=r"INPUT_BACKEND.*azure.*local"):
        project.defs()


def _edges(definitions: dg.Definitions) -> dict[str, set[str]]:
    return {
        spec.key.to_user_string(): {dep.asset_key.to_user_string() for dep in spec.deps}
        for spec in definitions.resolve_all_asset_specs()
    }


def _check_inventory(definitions: dg.Definitions, graph: dict[str, set[str]]) -> None:
    specs = definitions.resolve_all_asset_specs()
    azure = [spec for spec in specs if spec.key.path[0] == "input"]
    files = load_manifest()
    assert {spec.key for spec in azure} == {input_key(item) for item in files}
    for spec in azure:
        assert spec.kinds == {"azure"}
        assert definitions.resolve_assets_def(spec.key).is_materializable
    assert set(TopologicalSorter(graph).static_order()) == graph.keys()
    collections: dict[str, set[str]] = {}
    for item in files:
        if item.member is not None:
            key = input_key(item)
            group = "/".join(["collection", *key.path[1:-1]])
            collections.setdefault(group, set()).add(key.to_user_string())
    assert {
        k: v for k, v in graph.items() if k.startswith("collection/")
    } == collections

    for spec in specs:
        if spec.key.path[0] in {"ingest", "staging"}:
            assert not spec.key.path[1].isdigit(), spec.key
    for year in ("2010", "2020"):
        assert graph[f"staging/census/{year}"] == {f"ingest/census/{year}"}
        for level in ("ent", "mun", "loc", "ageb", "mza"):
            key = f"scince/{year}/{level}"
            assert graph[f"staging/{key}"] == {f"ingest/{key}"}
            assert f"staging/{key}" in graph[key]


def _check_mg_branch(definitions: dg.Definitions, layer: str) -> None:
    prepared = dg.AssetKey(["staging", "mg", "2020", layer])
    published = dg.AssetKey(["mg", "2020", layer])
    staging = definitions.resolve_assets_def(prepared)
    assert staging.get_io_manager_key_for_asset_key(prepared) == "postgres_manager"
    assert staging.keys_by_input_name == {
        "paths": dg.AssetKey(["collection", "geometry", "2020"])
    }
    spec = staging.get_asset_spec(prepared)
    assert spec.group_name == "staging/mg/2020"
    assert spec.metadata["schema"] == "staging"
    assert spec.metadata["table"] == f"mg_2020_{layer}_prepared"
    model = definitions.resolve_assets_def(published)
    assert model.get_asset_spec(published).group_name == "mg/2020"
    assert model.asset_deps[published] == {prepared}

    # A model retry must be selectable without the committed staging writer.
    selection = dg.AssetSelection.assets(published)
    graph = definitions.resolve_asset_graph()
    dg.define_asset_job(f"retry_{layer}", selection=selection).resolve(graph)
    assert selection.required_multi_asset_neighbors().resolve(graph) == {published}


def test_education_income_and_mg_graph(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    definitions = _load_offline(tmp_path, monkeypatch)
    graph = _edges(definitions)
    _check_inventory(definitions, graph)
    _check_mg_branch(definitions, "fm")
    _check_mg_branch(definitions, "sip")
    models = json.loads((tmp_path / "dbt/target/manifest.json").read_text())["nodes"]
    for layer in ("fm", "sip"):
        config = models[f"model.census_processing.mg_2020_{layer}"]["config"]
        assert config["materialized"] == "table"
        assert config["contract"]["enforced"] is True
    spatial = {"columns": ["geometry"], "type": "gist"}
    assert models["model.census_processing.mg_2020_fm"]["config"]["indexes"] == [
        spatial
    ]
    assert models["model.census_processing.mg_2020_sip"]["config"]["indexes"] == [
        spatial,
        {"columns": ["cvegeo"], "type": "btree"},
    ]
    producer = definitions.resolve_assets_def(
        dg.AssetKey(["staging", "income", "2020"])
    )
    assert producer.node_def is income.node_def
    assert "income" not in graph
    enigh = {"input/enigh/2018", "input/enigh/2020", "input/enigh/2022"}
    assert {k for k in graph if k.startswith("input/enigh/")} == enigh
    assert all(not graph[key] for key in enigh)
    assert not any(
        deps & {"input/enigh/2018", "input/enigh/2022"} for deps in graph.values()
    )
    assert (
        graph["staging/income/2020"]
        == graph["staging/segregation/2020"]
        == {
            "input/enigh/2020",
            "census/2020/ageb",
            "geometry/2020/ageb",
            "census/2020/mun",
            "geo_unit/2020/mun",
            "metropoli/2020",
        }
    )
    assert graph["income/2020"] == {"staging/income/2020", "census/2020/ageb"}
    selection = dg.AssetSelection.assets(dg.AssetKey(["income", "2020"])).upstream()
    dag = definitions.resolve_asset_graph()
    dg.define_asset_job("income_2020", selection=selection).resolve(dag)
    assert {key.to_user_string() for key in selection.resolve(dag)} & (
        enigh | {"staging/segregation/2020", "staging/income/2020"}
    ) == {"input/enigh/2020", "staging/income/2020"}

    inputs = {"input/imip/preescolar", "input/imip/primaria", "input/imip/secundaria"}
    assert all(not graph[key] for key in inputs)
    assert graph["collection/imip"] == inputs
    assert graph["staging/education/imip"] == {"collection/imip"}
    assert not graph["staging/education/location_corrections"]
    key = dg.AssetKey(["staging", "education", "location_decisions"])
    decisions = definitions.resolve_assets_def(key)
    assert decisions.get_io_manager_key_for_asset_key(key) == "decision_manager"
    assert (
        decisions.get_asset_spec(key).metadata["table"]
        == "sep_location_decisions_prepared"
    )
    assert graph[key.to_user_string()] == {
        "staging/education/formato_911",
        "staging/education/centros_trabajo",
        "staging/education/imip",
        "staging/education/location_corrections",
        "geometry/2020/mun",
        "geometry/2020/mza",
        "mg/2020/fm",
        "mg/2020/sip",
        "denue/2024_11",
        "denue/2025_05",
    }
    assert graph["education/formato_911"] == {
        "staging/education/formato_911",
        "staging/education/centros_trabajo",
        "staging/education/location_decisions",
        "staging/education/location_corrections",
        "geometry/2020/mun",
    }
    for model in ("sep_formato_911", "sep_centros_trabajo"):
        assert models[f"model.census_processing.{model}"]["config"]["indexes"] == [
            spatial
        ]
    publication = dg.AssetSelection.assets(
        dg.AssetKey(["education", "centros_trabajo"])
    ).upstream()
    dg.define_asset_job("education_publication", selection=publication).resolve(dag)
    assert key in publication.resolve(dag)
    assert graph["education/centros_trabajo"] == {
        "staging/education/centros_trabajo",
        "education/formato_911",
    }
    assert {k for k in graph if k.startswith("education/")} == {
        "education/centros_trabajo",
        "education/formato_911",
    }
