from pathlib import Path

import pytest

import dagster as dg
from tests.azure_helpers import FakeAzure, input_assets

INPUTS = {
    "input/sep/formato_911/2024_2025": "EB inicio de cursos 2024-2025 CSV.zip",
    "input/sep/formato_911/2025_2026": "EB inicio de cursos 2025-2026 CSV.zip",
    "input/sep/catalogue/2024": "Catalogo_SIC_2024.csv",
    "input/sep/catalogue/2025": "CNCT_DA_2025_13112025.csv",
    "input/imip/preescolar": "Preescolares.zip",
    "input/imip/primaria": "Primarias.zip",
    "input/imip/secundaria": "Secundarias.zip",
}


@pytest.mark.parametrize(("key", "filename"), INPUTS.items())
def test_education_inputs_materialize_independently(
    tmp_path: Path, key: str, filename: str
) -> None:
    inputs = input_assets(tmp_path, "education") | input_assets(tmp_path, "imip")
    assert inputs.keys() == INPUTS.keys()
    asset = inputs[key]
    assert asset.is_materializable
    assert not asset.asset_deps[asset.key]
    group = "/".join(key.split("/")[:2])
    assert asset.group_names_by_key[asset.key] == group
    blob = f"{group}/{filename}"
    result = dg.materialize(
        list(inputs.values()),
        selection=[asset.key],
        resources={"azure_blob_storage": FakeAzure({blob: b"fixture"})},
    )
    path = result.output_for_node(asset.op.name)
    assert path == tmp_path / "data" / blob
    assert path.read_bytes() == b"fixture"
