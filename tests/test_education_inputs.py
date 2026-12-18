from dataclasses import replace
from pathlib import Path

import pytest
import yaml

import dagster as dg
from census_processing.defs.assets.education.reconciliation.denue import PREFERRED
from census_processing.ingestion.builder import DatasetReader, build_assets
from census_processing.ingestion.education import READERS
from census_processing.input_manifest import InputFile, load_manifest
from tests.azure_helpers import FakeAzure
from tests.centros_trabajo_helpers import write_catalogue
from tests.formato_911_helpers import write_archive
from tests.sql_helpers import DBT

INPUTS = {
    "input/sep_formato_911/2024_2025": "sep/EB inicio de cursos 2024-2025 CSV.zip",
    "input/sep_formato_911/2025_2026": "sep/EB inicio de cursos 2025-2026 CSV.zip",
    "input/sep_centros_trabajo/2024": "sep/Catalogo_SIC_2024.csv",
    "input/sep_centros_trabajo/2025": "sep/CNCT_DA_2025_13112025.csv",
    "input/imip/preescolar": "imip/Preescolares.zip",
    "input/imip/primaria": "imip/Primarias.zip",
    "input/imip/secundaria": "imip/Secundarias.zip",
}


@pytest.fixture
def files() -> list[InputFile]:
    return [file for file in load_manifest() if file.dataset in READERS]


@pytest.mark.parametrize(("key", "filename"), INPUTS.items())
def test_education_inputs_materialize_independently(
    tmp_path: Path, files: list[InputFile], key: str, filename: str
) -> None:
    assets = build_assets(files, READERS, project_root=tmp_path)
    inputs = {a.key.to_user_string(): a for a in assets if a.key.path[0] == "input"}
    assert inputs.keys() == INPUTS.keys()
    asset = inputs[key]
    assert asset.is_materializable
    assert not asset.asset_deps[asset.key]
    group = "/".join(key.split("/")[:2])
    assert asset.group_names_by_key[asset.key] == group
    blob = f"input/{filename}"
    result = dg.materialize(
        list(inputs.values()),
        selection=[asset.key],
        resources={"azure_blob_storage": FakeAzure({blob: b"fixture"})},
    )
    path = result.output_for_node(asset.op.name)
    assert path == tmp_path / "data" / blob
    assert path.read_bytes() == b"fixture"


def test_staging_bindings_and_dbt_sources(
    tmp_path: Path, files: list[InputFile]
) -> None:
    assets = build_assets(reversed(files), READERS, project_root=tmp_path)
    staging = {a.key.to_user_string(): a for a in assets if a.key.path[0] == "staging"}
    bindings = {
        "centros_trabajo": (
            "sep_centros_trabajo_prepared",
            {
                "catalogue_2024": "input/sep_centros_trabajo/2024",
                "catalogue_2025": "input/sep_centros_trabajo/2025",
            },
        ),
        "formato_911": (
            "sep_formato_911_prepared",
            {
                "zip_2024_2025": "input/sep_formato_911/2024_2025",
                "zip_2025_2026": "input/sep_formato_911/2025_2026",
            },
        ),
        "imip": ("imip_prepared", {"archives": "collection/imip"}),
    }
    sources = yaml.safe_load((DBT / "models/sources.yml").read_text())["sources"]
    (source,) = (s for s in sources if s["name"] == "census_staging")
    assert len(staging) == len(bindings)
    for name, (table, inputs) in bindings.items():
        asset = staging[f"staging/education/{name}"]
        assert asset.is_materializable
        assert asset.keys_by_input_name == {
            arg: dg.AssetKey.from_user_string(key) for arg, key in inputs.items()
        }
        assert asset.get_io_manager_key_for_asset_key(asset.key) == "postgres_manager"
        metadata = asset.metadata_by_key[asset.key]
        assert metadata["schema"] == source["schema"] == "staging"
        assert metadata["table"] == table
        (entry,) = (t for t in source["tables"] if t["name"] == table)
        assert entry["config"]["meta"]["dagster"]["asset_key"] == asset.key.path


def test_sep_edition_order_and_acquisition_only_inputs(tmp_path: Path) -> None:
    manifest = tmp_path / "cycles.toml"
    manifest.write_text("""
[storage]
container = "census-processing"
blob_root = "input"
local_root = "data/input"

[datasets.sep_centros_trabajo.editions.2025]
reader = "sep_centros_trabajo"
file = "b.csv"
[datasets.sep_centros_trabajo.editions.2024]
reader = "sep_centros_trabajo"
file = "a.csv"
[datasets.sep_formato_911.editions.2025_2026]
reader = "sep_formato_911"
file = "later.zip"
[datasets.sep_formato_911.editions.2026_2027]
file = "future.zip"
[datasets.sep_formato_911.editions.2024_2025]
reader = "sep_formato_911"
file = "earlier.zip"
[datasets.denue.editions.2026_05]
file = "directory.zip"
""")
    assets = build_assets(load_manifest(manifest), READERS, project_root=tmp_path)
    assert {a.key.to_user_string() for a in assets} >= {
        "input/sep_formato_911/2026_2027",
        "input/denue/2026_05",
    }
    azure = FakeAzure(
        {
            "input/a.csv": write_catalogue(
                tmp_path, 2024, [{"c_estatus": "ACTIVO"}]
            ).read_bytes(),
            "input/b.csv": write_catalogue(
                tmp_path, 2025, [{"c_turno_1": "MATUTINO"}]
            ).read_bytes(),
            "input/earlier.zip": write_archive(tmp_path, "I2425", [{}]).read_bytes(),
            "input/later.zip": write_archive(tmp_path, "I2526", [{}]).read_bytes(),
        }
    )
    staging = {a.key.path[-1]: a for a in assets if a.key.path[0] == "staging"}
    result = dg.materialize(
        assets,
        selection=dg.AssetSelection.assets(*staging.values()).upstream(),
        resources={"azure_blob_storage": azure, "postgres_manager": dg.mem_io_manager},
    )
    catalogue = result.output_for_node(staging["centros_trabajo"].op.name)
    assert catalogue["catalogue_year"].tolist() == [2024, 2025]
    assert catalogue["c_estatus"].isna().tolist() == [False, True]
    assert catalogue.loc[1, "c_turno_1"] == "MATUTINO"
    reports = result.output_for_node(staging["formato_911"].op.name)
    assert reports["periodo"].tolist() == ["I2425", "I2526"]
    assert PREFERRED == {"I2425": "2024_11", "I2526": "2025_05"}


@pytest.mark.parametrize("missing", INPUTS)
def test_missing_required_inputs(
    tmp_path: Path, files: list[InputFile], missing: str
) -> None:
    retained = [file for file in files if "input/" + "/".join(file.identity) != missing]
    _, dataset, identifier = missing.split("/")
    with pytest.raises(ValueError, match=rf"inputs.toml.*{dataset}.*{identifier}"):
        build_assets(retained, READERS, project_root=tmp_path)


def test_invalid_education_shapes(tmp_path: Path, files: list[InputFile]) -> None:
    catalogue = next(f for f in files if f.dataset == "sep_centros_trabajo")
    with pytest.raises(ValueError, match=r"sep_centros_trabajo.*expected single"):
        build_assets(
            [replace(catalogue, member="other")], READERS, project_root=tmp_path
        )
    levels = [f for f in files if f.dataset == "imip"]
    with pytest.raises(ValueError, match=r"imip.*expected collection"):
        build_assets([replace(levels[0], member=None)], READERS, project_root=tmp_path)
    with pytest.raises(ValueError, match=r"imip/2025.*unversioned"):
        build_assets(
            [replace(f, edition="2025") for f in levels], READERS, project_root=tmp_path
        )


def test_duplicate_combined_output(tmp_path: Path, files: list[InputFile]) -> None:
    reader = READERS["sep_formato_911"]
    assert isinstance(reader, DatasetReader)
    duplicate = DatasetReader(lambda groups: list(reader.factory(groups)) * 2)
    with pytest.raises(ValueError, match="duplicate key staging/education/formato_911"):
        build_assets(
            files, READERS | {"sep_formato_911": duplicate}, project_root=tmp_path
        )
