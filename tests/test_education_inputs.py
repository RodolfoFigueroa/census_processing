import tomllib
from pathlib import Path

import yaml
from cfc_dagster_utils.components.dvc import DvcInputComponent

import dagster as dg

ROOT = Path(__file__).resolve().parents[1]
INPUTS = {
    "input/sep/formato_911/2024_2025": "EB inicio de cursos 2024-2025 CSV.zip",
    "input/sep/formato_911/2025_2026": "EB inicio de cursos 2025-2026 CSV.zip",
    "input/sep/catalogue/2024": "Catalogo_SIC_2024.csv",
    "input/sep/catalogue/2025": "CNCT_DA_2025_13112025.csv",
}


def test_sep_inputs_are_independently_observable() -> None:
    tree = dg.ComponentTree.for_project(ROOT)
    defs = tree.build_defs_at_path("components/education")
    specs = defs.resolve_all_asset_specs()
    assert {spec.key.to_user_string() for spec in specs} == INPUTS.keys()
    for spec in specs:
        asset = defs.resolve_assets_def(spec.key)
        assert asset.is_observable
        assert not asset.asset_deps[spec.key]

    paths = {
        component.key.to_user_string(): component.dvc_file
        for component in tree.get_all_components(DvcInputComponent)
        if component.key.path[:2] == ["input", "sep"]
    }
    assert paths == {key: f"data/input/sep/{name}.dvc" for key, name in INPUTS.items()}


def test_each_sep_descriptor_tracks_one_registered_file() -> None:
    sources = tomllib.loads((ROOT / "SOURCES.toml").read_text())["input"]["sep"]
    folder = ROOT / "data/input/sep"
    assert not folder.with_suffix(".dvc").exists()
    assert set(sources) == set(INPUTS.values())
    for name in INPUTS.values():
        descriptor = yaml.safe_load((folder / f"{name}.dvc").read_text())
        (output,) = descriptor["outs"]
        assert output["path"] == name
        assert output["hash"] == "md5"
        assert len(output["md5"]) == 32
        assert output["size"] > 0
