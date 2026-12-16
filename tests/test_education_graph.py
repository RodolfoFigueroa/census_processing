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
        component.write_state_to_path(state)
        return component.build_defs_from_state(context, state)

    monkeypatch.setattr(DbtProjectComponent, "build_defs", fresh_graph)
    with (
        patch.object(
            AzureBlobStorageResource, "get_client", side_effect=AssertionError
        ),
        patch("psycopg2.connect", side_effect=AssertionError),
    ):
        definitions = project.defs()
        dg.Definitions.validate_loadable(definitions)
    assert not (tmp_path / "data/input").exists()
    return definitions


def test_education_and_income_graph(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    definitions = _load_offline(tmp_path, monkeypatch)
    specs = definitions.resolve_all_asset_specs()
    azure = [spec for spec in specs if spec.key.path[0] == "input"]
    assert len(azure) == 32
    for spec in azure:
        assert spec.kinds == {"azure"}
        assert definitions.resolve_assets_def(spec.key).is_materializable
    graph = {
        spec.key.to_user_string(): {dep.asset_key.to_user_string() for dep in spec.deps}
        for spec in specs
    }
    # Add three ENIGH keys and merge the old bare income key into the dbt source.
    assert len(list(TopologicalSorter(graph).static_order())) == len(graph) == 164
    producer = definitions.resolve_assets_def(
        dg.AssetKey(["staging", "2020", "income"])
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
        graph["staging/2020/income"]
        == graph["H"]
        == {
            "input/enigh/2020",
            "census/2020/ageb",
            "geometry/2020/ageb",
            "census/2020/mun",
            "geo_unit/2020/mun",
            "metropoli/2020",
        }
    )
    assert graph["income/2020"] == {"staging/2020/income", "census/2020/ageb"}
    selection = dg.AssetSelection.assets(dg.AssetKey(["income", "2020"])).upstream()
    dag = definitions.resolve_asset_graph()
    dg.define_asset_job("income_2020", selection=selection).resolve(dag)
    assert {key.to_user_string() for key in selection.resolve(dag)} & (
        enigh | {"H", "staging/2020/income"}
    ) == {"input/enigh/2020", "staging/2020/income"}

    inputs = {"input/imip/preescolar", "input/imip/primaria", "input/imip/secundaria"}
    assert all(not graph[key] for key in inputs)
    assert graph["staging/education/imip"] == inputs
    assert not graph["staging/education/location_corrections"]
    assert graph["education/formato_911"] == {
        "staging/education/formato_911",
        "staging/education/centros_trabajo",
        "staging/education/imip",
        "staging/education/location_corrections",
        "geometry/2020/mun",
    }
    assert graph["education/centros_trabajo"] == {
        "staging/education/centros_trabajo",
        "education/formato_911",
    }
    assert {k for k in graph if k.startswith("education/")} == {
        "education/centros_trabajo",
        "education/formato_911",
    }
