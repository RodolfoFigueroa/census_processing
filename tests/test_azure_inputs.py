from pathlib import Path

import geopandas as gpd
import pytest
from cfc_dagster_utils.components.azure import AzureBlobInputComponent
from shapely.geometry import Point

import dagster as dg
from census_processing import defs
from census_processing.defs.assets.centroid import centroids
from census_processing.defs.assets.conapo import conapo_mun_prepared
from tests.azure_helpers import FakeAzure, input_assets

CONAPO = "input/00_Republica_mexicana.zip"
CENTROIDS = "input/centroids/historical/"


def test_centroids_materialize_and_read_geopackages(tmp_path: Path) -> None:
    source = tmp_path / "example.gpkg"
    gpd.GeoDataFrame(geometry=[Point(-100, 20)], crs=4326).to_file(source)
    asset = input_assets(tmp_path, "centroids/historical")["input/centroids/historical"]
    assert asset.group_names_by_key[asset.key] == "input/centroids"
    assert centroids.keys_by_input_name == {"centroid_dir": asset.key}
    assert centroids.metadata_by_key[centroids.key]["table"] == (
        "centroids_historical_prepared"
    )
    result = dg.materialize(
        [asset, centroids],
        resources={
            "azure_blob_storage": FakeAzure(
                {
                    CENTROIDS + "001.gpkg": source.read_bytes(),
                    CENTROIDS + "023.gpkg": source.read_bytes(),
                    CENTROIDS + "nested/notes.txt": b"other",
                }
            ),
            "postgres_manager": dg.mem_io_manager,
        },
    )
    path = result.output_for_node(asset.op.name)
    assert path == tmp_path / "data" / CENTROIDS
    assert (path / "nested/notes.txt").read_bytes() == b"other"
    frame = result.output_for_node(centroids.op.name)
    assert list(frame.columns) == ["cve_met", "geometry"]
    assert sorted(frame["cve_met"]) == ["001", "023"]
    assert frame.geometry.tolist() == [Point(-100, 20)] * 2
    assert frame.crs.to_epsg() == 4326


def test_blob_name_with_spaces_passes_absolute_path(tmp_path: Path) -> None:
    name = "input/a file with spaces.csv"
    component = AzureBlobInputComponent(
        key=dg.AssetKey("example"),
        container="census-processing",
        blob=name,
        destination=f"data/{name}",
    )
    tree = dg.ComponentTree.from_module(defs, project_root=tmp_path)
    (asset,) = component.build_defs(tree.load_context).assets or []
    assert isinstance(asset, dg.AssetsDefinition)

    @dg.asset
    def contents(example: Path) -> bytes:
        assert example == tmp_path / "data" / name
        return example.read_bytes()

    result = dg.materialize(
        [asset, contents], resources={"azure_blob_storage": FakeAzure({name: b"data"})}
    )
    assert result.output_for_node("contents") == b"data"


@pytest.mark.parametrize(
    ("component", "reader", "azure", "operation"),
    [
        ("conapo", conapo_mun_prepared, FakeAzure({}), "inspect blob"),
        ("centroids/historical", centroids, FakeAzure({}), "list prefix"),
        (
            "conapo",
            conapo_mun_prepared,
            FakeAzure({CONAPO: b"bad"}, truncate=True),
            "stage download",
        ),
    ],
)
def test_failed_acquisition_stops_reader(
    tmp_path: Path,
    component: str,
    reader: dg.AssetsDefinition,
    azure: FakeAzure,
    operation: str,
) -> None:
    (asset,) = input_assets(tmp_path, component).values()
    with pytest.raises(dg.Failure, match=operation):
        dg.materialize(
            [asset, reader],
            resources={
                "azure_blob_storage": azure,
                "postgres_manager": dg.mem_io_manager,
            },
        )


@pytest.mark.parametrize(
    ("component", "name"),
    [("conapo", CONAPO), ("centroids/historical", CENTROIDS + "001.gpkg")],
)
def test_unmanaged_destinations_are_preserved(
    tmp_path: Path, component: str, name: str
) -> None:
    target = tmp_path / "data" / name
    target.parent.mkdir(parents=True)
    target.write_bytes(b"original")
    (asset,) = input_assets(tmp_path, component).values()
    with pytest.raises(dg.Failure, match="verify destination ownership"):
        dg.materialize(
            [asset], resources={"azure_blob_storage": FakeAzure({name: b"replacement"})}
        )
    assert target.read_bytes() == b"original"
