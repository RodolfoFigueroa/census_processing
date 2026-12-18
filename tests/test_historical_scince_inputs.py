from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import cabarchive
import pytest
import rarfile
import yaml

import dagster as dg
from census_processing.defs.assets.geometry.geometry_1990.ageb import (
    load_1990_ageb_geometries,
)
from census_processing.defs.assets.geometry.geometry_1990.mun import geometry_1990_mun
from census_processing.defs.assets.scince.scince_1990 import scince_1990
from census_processing.defs.assets.scince.scince_2000 import scince_2000
from census_processing.ingestion.builder import build_assets
from census_processing.ingestion.historical import READERS
from census_processing.input_manifest import load_manifest
from tests.azure_helpers import FakeAzure
from tests.sql_helpers import DBT


def test_historical_graph_and_dbt_contracts(tmp_path: Path) -> None:
    files = [file for file in load_manifest() if file.reader in READERS]
    assets = build_assets(files, READERS, project_root=tmp_path)
    assert not (tmp_path / "data").exists()
    acquisitions = [a for a in assets if a.key.path[0] == "input"]
    assert len(files) == len(acquisitions) == 7
    assert {a.key.to_user_string() for a in acquisitions} == {
        "input/census/1990",
        "input/scince/1990",
        "input/scince/2000",
        "input/geometry_ageb/1990",
        "input/geometry_mun/1990",
        "input/geometry/2000",
        "input/geometry/2010",
    }
    source = yaml.safe_load((DBT / "models/sources.yml").read_text())["sources"][0]
    tables = {
        table["name"]: table["config"]["meta"]["dagster"]["asset_key"]
        for table in source["tables"]
    }
    staging = [a for a in assets if a.key.path[0] == "staging"]
    assert {a.key.to_user_string() for a in staging} == {
        "staging/census/1990",
        "staging/scince/1990",
        "staging/scince/2000",
        "staging/geometry/1990/ageb",
        "staging/geometry/1990/mun",
        "staging/geometry/1990/ent",
        "staging/geometry/2000/ageb",
        "staging/geometry/2010/ent",
        "staging/geometry/2010/mun",
        "staging/geometry/2010/loc",
        "staging/geometry/2010/ageb",
    }
    for asset in staging:
        metadata = asset.metadata_by_key[asset.key]
        assert metadata["schema"] == source["schema"] == "staging"
        assert tables[metadata["table"]] == asset.key.path
        assert asset.get_io_manager_key_for_asset_key(asset.key) == "postgres_manager"


def test_geometry_requires_scince_declaration(tmp_path: Path) -> None:
    files = [file for file in load_manifest() if file.dataset == "geometry_ageb"]
    with pytest.raises(
        ValueError, match=r"geometry_ageb/1990.*scince_rar.*input/scince/1990"
    ):
        build_assets(files, READERS, project_root=tmp_path)


@pytest.mark.parametrize(
    ("level", "blob", "reader"),
    [
        ("ageb", "input/1990/AGEBs 90_TecMonty_aj.zip", load_1990_ageb_geometries),
        ("mun", "input/1990/muni_1990gw.zip", geometry_1990_mun),
    ],
)
def test_geometry_blob_materializes_independently(
    tmp_path: Path, level: str, blob: str, reader: dg.AssetsDefinition
) -> None:
    files = [file for file in load_manifest() if file.reader in READERS]
    assets = build_assets(files, READERS, project_root=tmp_path)
    by_key = {asset.key.to_user_string(): asset for asset in assets}
    source = by_key[f"input/geometry_{level}/1990"]
    assert by_key[f"staging/geometry/1990/{level}"] is reader
    assert source.group_names_by_key[source.key] == f"input/geometry_{level}"
    assert reader.keys_by_input_name["geometry_zip"] == source.key
    result = dg.materialize(
        [source], resources={"azure_blob_storage": FakeAzure({blob: b"geometry"})}
    )
    path = result.output_for_node(source.op.name)
    assert path == tmp_path / "data" / blob
    assert path.read_bytes() == b"geometry"


def zip_member(name: str, data: bytes) -> bytes:
    stream = BytesIO()
    with ZipFile(stream, "w") as archive:
        archive.writestr(name, data)
    return stream.getvalue()


def scince_fixture(year: int) -> bytes:
    if year == 1990:
        return zip_member("SCINCE/10/10010001.PNF", b"001-A" + b"\x0842" * 71)
    cab = cabarchive.CabArchive()
    cab["data_010010001.DBP"] = cabarchive.CabFile(b"001-A" + b" 42" * 170)
    nested = zip_member("state/Data.Cab", cab.save())
    return zip_member("censo2000_scince/state.rar", nested)


@pytest.mark.parametrize(
    ("year", "blob", "graph"),
    [
        (1990, "input/1990/SCINCE1990.rar", scince_1990),
        (2000, "input/2000/censo2000_scince.zip", scince_2000),
    ],
)
def test_scince_graph_reads_downloaded_archive(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    year: int,
    blob: str,
    graph: dg.AssetsDefinition,
) -> None:
    # Use ZIP stand-ins at the RAR boundary to avoid external extraction tools.
    monkeypatch.setattr(rarfile, "RarFile", ZipFile)
    files = [file for file in load_manifest() if file.identity == ("scince", str(year))]
    source, reader = build_assets(files, READERS, project_root=tmp_path)
    assert reader is graph
    assert source.group_names_by_key[source.key] == "input/scince"
    assert graph.metadata_by_key[graph.key]["table"] == f"scince_{year}_prepared"
    assert graph.keys_by_input_name == {"scince_archive": source.key}
    if year == 1990:
        assert load_1990_ageb_geometries.keys_by_input_name["scince_rar"] == source.key
    result = dg.materialize(
        [source, graph],
        resources={
            "azure_blob_storage": FakeAzure({blob: scince_fixture(year)}),
            "postgres_manager": dg.mem_io_manager,
        },
    )
    assert result.output_for_node(source.op.name) == tmp_path / "data" / blob
    frame = result.output_for_node(graph.node_def.name)
    indicators = 71 if year == 1990 else 170
    assert frame.columns.tolist() == [
        "cvegeo",
        *[f"pob{i}" for i in range(1, indicators + 1)],
    ]
    assert frame.iloc[0].tolist() == ["010010001001A", *([42] * indicators)]
