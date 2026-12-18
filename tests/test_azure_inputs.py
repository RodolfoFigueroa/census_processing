from pathlib import Path

import geopandas as gpd
import pytest
from cfc_dagster_utils.components.azure import AzureBlobInputComponent
from shapely.geometry import Point

import dagster as dg
from census_processing import defs
from census_processing.ingestion.builder import build_assets, input_key
from census_processing.ingestion.centroids import READERS
from census_processing.input_manifest import load_manifest
from tests.azure_helpers import FakeAzure

BLOB = "input/a file with spaces.csv"


def test_production_centroid_graph(tmp_path: Path) -> None:
    files = [f for f in load_manifest() if f.dataset == "historical_centroids"]
    *inputs, collection, staging = build_assets(files, READERS, project_root=tmp_path)
    assert len(inputs) == len(files)
    assert collection.key == dg.AssetKey(["collection", "historical_centroids"])
    assert set(collection.keys_by_input_name.values()) == {input_key(f) for f in files}
    assert staging.keys_by_input_name == {"paths": collection.key}
    assert staging.key == dg.AssetKey(["staging", "centroids", "historical"])
    assert staging.metadata_by_key[staging.key]["schema"] == "staging"
    assert (
        staging.metadata_by_key[staging.key]["table"] == "centroids_historical_prepared"
    )


@pytest.fixture
def centroid_assets(tmp_path: Path) -> list[dg.AssetsDefinition]:
    manifest = tmp_path / "sample.toml"
    manifest.write_text(
        """
[storage]
container = "census-processing"
blob_root = "input"
local_root = "data/input"

[datasets.historical_centroids]
reader = "historical_centroids"
directory = "points"
files = { "02.2.03" = "west.gpkg", "01.1.01" = "east.gpkg" }
"""
    )
    return build_assets(
        load_manifest(manifest), READERS, project_root=tmp_path, manifest_path=manifest
    )


def geopackage(root: Path, longitude: int) -> bytes:
    source = root / f"sample_{abs(longitude)}.gpkg"
    gpd.GeoDataFrame(geometry=[Point(longitude, 20)], crs=4326).to_file(source)
    return source.read_bytes()


def test_centroid_membership_and_order(
    tmp_path: Path, centroid_assets: list[dg.AssetsDefinition]
) -> None:
    *_, collection, staging = centroid_assets
    paths = {"02.2.03": tmp_path / "west", "01.1.01": tmp_path / "east"}
    result = collection(
        member_01_1_01=paths["01.1.01"], member_02_2_03=paths["02.2.03"]
    )
    assert isinstance(result, dict)
    assert list(result.items()) == list(paths.items())
    with pytest.raises(ValueError, match=r"missing .*02\.2\.03"):
        staging({"01.1.01": paths["01.1.01"]})
    with pytest.raises(ValueError, match=r"unexpected .*other"):
        staging({**paths, "other": tmp_path / "unused"})
    with pytest.raises(ValueError, match="absolute path"):
        staging({**paths, "01.1.01": Path("relative")})


def test_centroid_retry_and_persisted_paths(
    tmp_path: Path, centroid_assets: list[dg.AssetsDefinition]
) -> None:
    *_, collection, staging = centroid_assets
    west_blob, east_blob = "input/points/west.gpkg", "input/points/east.gpkg"
    azure = FakeAzure(
        {west_blob: geopackage(tmp_path, -101), east_blob: geopackage(tmp_path, -99)}
    )
    target = tmp_path / "data" / west_blob
    target.parent.mkdir(parents=True)
    (target.parent / "extra.gpkg").write_bytes(azure.blobs[east_blob])
    resources = {
        "azure_blob_storage": azure,
        "postgres_manager": dg.mem_io_manager,
        "io_manager": dg.FilesystemIOManager(base_dir=str(tmp_path / "outputs")),
    }
    acquired = dg.materialize(
        centroid_assets,
        resources=resources,
        selection=dg.AssetSelection.key_prefixes("input"),
    )
    assert acquired.success
    assert not acquired.asset_materializations_for_node(collection.op.name)
    assert not acquired.asset_materializations_for_node(staging.op.name)
    assert set(azure.downloads) == {west_blob, east_blob}

    # Materialize a collection from persisted paths without rechecking Azure.
    azure.inspections.clear()
    initial = dg.materialize(
        centroid_assets, resources=resources, selection=[collection.key, staging.key]
    )
    assert initial.success
    assert not azure.inspections

    # A partial refresh leaves the previous collection pointing at mixed versions.
    old_west = azure.blobs[west_blob]
    azure.downloads.clear()
    azure.blobs[west_blob] = geopackage(tmp_path, -103)
    azure.blobs[east_blob] = geopackage(tmp_path, -98)
    azure.md5_overrides[west_blob] = None
    failed = dg.materialize(centroid_assets, resources=resources, raise_on_error=False)
    assert not failed.success
    assert not failed.asset_materializations_for_node(collection.op.name)
    assert not failed.asset_materializations_for_node(staging.op.name)
    assert azure.downloads == [east_blob]
    assert target.read_bytes() == old_west
    assert (tmp_path / "data" / east_blob).read_bytes() == azure.blobs[east_blob]

    azure.inspections.clear()
    azure.md5_overrides.clear()
    retried = dg.materialize(centroid_assets, resources=resources)
    assert set(azure.inspections) == {west_blob, east_blob}
    assert azure.downloads == [east_blob, west_blob]
    assert list(retried.output_for_node(collection.op.name).items()) == [
        ("02.2.03", target),
        ("01.1.01", tmp_path / "data" / east_blob),
    ]
    frame = retried.output_for_node(staging.op.name)
    assert isinstance(frame, gpd.GeoDataFrame)
    assert list(frame.columns) == ["cve_met", "geometry"]
    assert frame["cve_met"].tolist() == ["02.2.03", "01.1.01"]
    assert frame.geometry.tolist() == [Point(-103, 20), Point(-98, 20)]
    assert frame.crs is not None
    assert frame.crs.to_epsg() == 4326

    azure.inspections.clear()
    azure.blobs.clear()
    target.write_bytes(geopackage(tmp_path, -102))
    reloaded = dg.materialize(
        centroid_assets, resources=resources, selection=[staging.key]
    )
    assert reloaded.output_for_node(staging.op.name).geometry.tolist() == [
        Point(-102, 20),
        Point(-98, 20),
    ]
    assert not azure.inspections


@pytest.fixture
def blob_asset(tmp_path: Path) -> dg.AssetsDefinition:
    component = AzureBlobInputComponent(
        key=dg.AssetKey("example"),
        container="census-processing",
        blob=BLOB,
        destination=f"data/{BLOB}",
    )
    tree = dg.ComponentTree.from_module(defs, project_root=tmp_path)
    (asset,) = component.build_defs(tree.load_context).assets or []
    assert isinstance(asset, dg.AssetsDefinition)
    return asset


def acquire(asset: dg.AssetsDefinition, azure: FakeAzure) -> Path:
    @dg.asset
    def contents(example: Path) -> bytes:
        return example.read_bytes()

    result = dg.materialize_to_memory(
        [asset, contents], resources={"azure_blob_storage": azure}
    )
    path = result.output_for_node(asset.op.name)
    assert isinstance(path, Path)
    assert path.is_absolute()
    assert result.output_for_node("contents") == path.read_bytes()
    return path


def test_blob_name_with_spaces_passes_absolute_path(
    tmp_path: Path, blob_asset: dg.AssetsDefinition
) -> None:
    azure = FakeAzure({BLOB: b"data"})
    path = acquire(blob_asset, azure)
    assert path == tmp_path / "data" / BLOB
    assert path.read_bytes() == b"data"
    assert azure.downloads == [BLOB]


def test_first_access_reuses_matching_file_and_refreshes_same_size_change(
    tmp_path: Path, blob_asset: dg.AssetsDefinition
) -> None:
    target = tmp_path / "data" / BLOB
    target.parent.mkdir(parents=True)
    target.write_bytes(b"old")
    azure = FakeAzure({BLOB: b"old"})
    assert acquire(blob_asset, azure) == target
    assert target.read_bytes() == b"old"
    assert azure.downloads == []

    azure.blobs[BLOB] = b"new"
    assert acquire(blob_asset, azure) == target
    assert target.read_bytes() == b"new"
    assert azure.downloads == [BLOB]


@pytest.mark.parametrize(
    ("failure", "operation", "downloads"),
    [
        ("missing", "inspect blob", 0),
        ("no_md5", "Content-MD5", 0),
        ("wrong_md5", "download and verify blob", 1),
        ("truncated", "download and verify blob", 1),
    ],
)
def test_failed_acquisition_preserves_previous_file_and_allows_retry(
    tmp_path: Path,
    blob_asset: dg.AssetsDefinition,
    failure: str,
    operation: str,
    downloads: int,
) -> None:
    target = tmp_path / "data" / BLOB
    target.parent.mkdir(parents=True)
    target.write_bytes(b"old")
    azure = FakeAzure({BLOB: b"new"})
    if failure == "missing":
        del azure.blobs[BLOB]
    elif failure == "no_md5":
        azure.md5_overrides[BLOB] = None
    elif failure == "wrong_md5":
        azure.md5_overrides[BLOB] = bytes(16)
    else:
        azure.streams[BLOB] = b"ne"

    with pytest.raises(dg.Failure, match=operation):
        acquire(blob_asset, azure)
    assert target.read_bytes() == b"old"
    assert azure.downloads == [BLOB] * downloads

    azure.blobs[BLOB] = b"new"
    azure.md5_overrides.clear()
    azure.streams.clear()
    assert acquire(blob_asset, azure) == target
    assert target.read_bytes() == b"new"
    assert azure.downloads == [BLOB] * (downloads + 1)
