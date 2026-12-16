from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import cabarchive
import pytest
import rarfile

import dagster as dg
from census_processing.defs.assets.geometry.geometry_1990.ageb import (
    load_1990_ageb_geometries,
)
from census_processing.defs.assets.geometry.geometry_1990.mun import geometry_1990_mun
from census_processing.defs.assets.scince.scince_1990 import scince_1990
from census_processing.defs.assets.scince.scince_2000 import scince_2000
from tests.azure_helpers import FakeAzure, input_assets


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
    source = input_assets(tmp_path, f"geometry/1990/{level}")[
        f"input/1990/geometry/{level}"
    ]
    assert source.group_names_by_key[source.key] == "input/1990"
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
    source = input_assets(tmp_path, f"scince/{year}")[f"input/{year}/scince"]
    assert source.group_names_by_key[source.key] == f"input/{year}"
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
