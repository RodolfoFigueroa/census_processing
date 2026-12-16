from graphlib import TopologicalSorter
from pathlib import Path

import pytest
from dagster_dbt import DbtProjectComponent

import dagster as dg
from census_processing.definitions import defs
from census_processing.readers import imip


def test_education_graph(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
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
    graph = {
        spec.key.to_user_string(): {dep.asset_key.to_user_string() for dep in spec.deps}
        for spec in defs().resolve_all_asset_specs()
    }
    assert len(list(TopologicalSorter(graph).static_order())) == len(graph) == 162
    inputs = {"input/imip/" + level for level in imip.ARCHIVES}
    assert len(inputs) == 3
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
