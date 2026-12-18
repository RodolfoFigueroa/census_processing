from dataclasses import replace
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import geopandas as gpd
import pytest
from pyogrio.errors import DataSourceError
from shapely.geometry import box

import dagster as dg
from census_processing.defs.assets.geometry.geometry_2000.ageb import geometry_2000_ageb
from census_processing.defs.assets.geometry.geometry_2010 import geometry_2010_assets
from census_processing.defs.assets.mesh import mesh_factory
from census_processing.ingestion.builder import build_assets
from census_processing.ingestion.geometry import READERS as GEOMETRY_READERS
from census_processing.ingestion.historical import READERS as HISTORICAL_READERS
from census_processing.ingestion.single import READERS
from census_processing.input_manifest import InputFile, load_manifest
from tests.azure_helpers import FakeAzure

POLYGON = box(-100, 20, -99, 21)


@pytest.fixture
def geometry_files() -> list[InputFile]:
    return [file for file in load_manifest() if file.reader == "geometry"]


def test_geometry_collection(tmp_path: Path, geometry_files: list[InputFile]) -> None:
    assets = build_assets(geometry_files, GEOMETRY_READERS, project_root=tmp_path)
    assert not (tmp_path / "data").exists()
    sources = [a for a in assets if a.key.path[0] == "input"]
    (collection,) = [a for a in assets if a.key.path[0] == "collection"]
    assert collection.key.path == ["collection", "geometry", "2020"]
    assert len(sources) == 32
    assert collection.dependency_keys == {a.key for a in sources}
    readers = [a for a in assets if a.key.path[0] == "staging"]
    assert {tuple(a.key.path[1:]) for a in readers} == {
        *(
            ("geometry", "2020", level)
            for level in ("ent", "mun", "loc", "ageb", "mza")
        ),
        ("mg", "2020", "fm"),
        ("mg", "2020", "sip"),
    }
    for reader in readers:
        assert reader.keys_by_input_name == {"paths": collection.key}
        assert reader.get_io_manager_key_for_asset_key(reader.key) == "postgres_manager"
        meta = reader.metadata_by_key[reader.key]
        assert meta["schema"] == "staging"
        assert meta["table"] == "_".join([*reader.key.path[1:], "prepared"])
        with pytest.raises(ValueError, match=r"missing .*32"):
            reader({})

    azure = FakeAzure({file.blob: b"fixture" for file in geometry_files})
    result = dg.materialize(
        [*sources, collection], resources={"azure_blob_storage": azure}
    )
    paths = result.output_for_node(collection.op.name)
    assert list(paths.items()) == [
        (file.member, tmp_path / file.destination) for file in geometry_files
    ]
    assert paths["01"].name == "01_aguascalientes.zip"
    assert sorted(azure.downloads) == sorted(azure.blobs)


@pytest.mark.parametrize(
    ("state", "reason"),
    [
        ("01", "duplicate key input/geometry/2020/01"),
        (None, "missing .*32"),
        ("33", "missing .*32.*unexpected .*33"),
    ],
)
def test_invalid_geometry_states(
    tmp_path: Path, geometry_files: list[InputFile], state: str | None, reason: str
) -> None:
    last = geometry_files.pop()
    if state:
        geometry_files.append(replace(last, member=state))
    with pytest.raises(ValueError, match=reason):
        build_assets(geometry_files, GEOMETRY_READERS, project_root=tmp_path)


@pytest.mark.parametrize(
    ("year", "blob"),
    [
        ("2000", "input/2000/702825292843_s.zip"),
        ("2010", "input/2010/702825292812_s.zip"),
    ],
)
def test_historical_geometry_bindings(tmp_path: Path, year: str, blob: str) -> None:
    files = [file for file in load_manifest() if file.identity == ("geometry", year)]
    source, *readers = build_assets(files, HISTORICAL_READERS, project_root=tmp_path)
    assert source.key.path == ["input", "geometry", year]
    assert readers == ([geometry_2000_ageb] if year == "2000" else geometry_2010_assets)
    for reader in readers:
        assert reader.keys_by_input_name == {"geometry_zip": source.key}
        assert (
            reader.op.input_def_named("geometry_zip").dagster_type.typing_type is Path
        )
        assert reader.get_io_manager_key_for_asset_key(reader.key) == "postgres_manager"
    result = dg.materialize(
        [source], resources={"azure_blob_storage": FakeAzure({blob: b"fixture"})}
    )
    assert result.output_for_node(source.op.name) == tmp_path / "data" / blob
    assert (tmp_path / "data" / blob).read_bytes() == b"fixture"


def archive(members: dict[str, bytes]) -> bytes:
    stream = BytesIO()
    with ZipFile(stream, "w") as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    return stream.getvalue()


def shapefile(directory: Path, stem: str, **fields: list[str]) -> dict[str, bytes]:
    rows = len(next(iter(fields.values())))
    gpd.GeoDataFrame(fields, geometry=[POLYGON] * rows, crs=4326).to_file(
        directory / f"{stem}.shp"
    )
    return {path.name: path.read_bytes() for path in directory.glob(f"{stem}.*")}


def read_frame(
    reader: dg.AssetsDefinition, path: Path | dict[str, Path], table: str
) -> gpd.GeoDataFrame:
    metadata = reader.metadata_by_key[reader.key]
    assert (metadata["schema"], metadata["table"]) == ("staging", table)
    frame = reader(path)
    assert isinstance(frame, gpd.GeoDataFrame)
    assert frame.crs is not None
    assert frame.crs.to_epsg() == 6372
    assert frame.geometry.is_valid.all()
    return frame


def test_ageb_2000_nested_archive(tmp_path: Path) -> None:
    path = tmp_path / "ageb boundaries.zip"
    inner = archive(shapefile(tmp_path, "ageb", CLVAGB=["01-002-0003-004A"]))
    path.write_bytes(archive({"mgau2000.zip": inner}))
    frame = read_frame(geometry_2000_ageb, path, "geometry_2000_ageb_prepared")
    assert frame.columns.tolist() == ["cvegeo", "geometry"]
    assert frame["cvegeo"].tolist() == ["010020003004A"]


def test_geometry_2010_levels(tmp_path: Path) -> None:
    path = tmp_path / "historical geometry.zip"
    fields = {"CVE_ENT": ["1"], "CVE_MUN": ["2"], "CVE_LOC": ["3"]}
    members = {
        "mge2010v5_0.zip": archive(shapefile(tmp_path, "Entidades_2010_5", **fields)),
        "mgm2010v5_0.zip": archive(shapefile(tmp_path, "Municipios_2010_5", **fields)),
        "mglu2010v5_0.zip": archive(
            shapefile(tmp_path, "Localidades_urbanas_2010_5", **fields)
        ),
        "mgau2010v5_0.zip": archive(
            shapefile(tmp_path, "AGEB_urb_2010_5", CVEGEO=["010020003004A"])
        ),
    }
    path.write_bytes(archive(members))
    codes = {"ent": "01", "mun": "01002", "loc": "010020003", "ageb": "010020003004A"}
    readers = {asset.key.path[-1]: asset for asset in geometry_2010_assets}
    assert readers.keys() == codes.keys()
    for level, reader in readers.items():
        frame = read_frame(reader, path, f"geometry_2010_{level}_prepared")
        assert frame.columns.tolist() == ["cvegeo", "geometry"]
        assert frame["cvegeo"].tolist() == [codes[level]]


def test_geometry_2020_state_archives(
    tmp_path: Path, geometry_files: list[InputFile]
) -> None:
    assets = build_assets(geometry_files, GEOMETRY_READERS, project_root=tmp_path)
    paths = {}
    (tmp_path / "01_stale.zip").write_bytes(b"undeclared")
    levels = {
        "ent": ("ent", ""),
        "mun": ("mun", "002"),
        "loc": ("l", "0020003"),
        "ageb": ("a", "0020003004A"),
        "mza": ("m", "0020003004A005"),
    }
    for file in reversed(geometry_files):
        state = file.member
        assert state is not None
        path = tmp_path / Path(file.destination).name
        paths[state] = path
        with ZipFile(path, "w") as zf:
            for suffix, code in levels.values():
                fields = {"CVEGEO": [f"{state}{code}"]}
                if suffix == "m":
                    fields["CVEGEO"].append(f"{state}0020003004A006")
                    fields["AMBITO"] = ["Urbana", "Rural"]
                files = shapefile(tmp_path, f"{state}{suffix}", **fields)
                for name, data in files.items():
                    zf.writestr(f"{path.stem}/{name}", data)
    readers = {
        a.key.path[-1]: a for a in assets if a.key.path[:2] == ["staging", "geometry"]
    }
    assert readers.keys() == levels.keys()
    for level, reader in readers.items():
        frame = read_frame(reader, paths, f"geometry_2020_{level}_prepared")
        assert frame.columns.tolist() == ["cvegeo", "geometry"]
        assert frame["cvegeo"].tolist() == [
            f"{state:02d}{levels[level][1]}" for state in range(1, 33)
        ]


@pytest.mark.parametrize("member", ["wrong/01ent.shp", "01_fixture/02ent.shp"])
def test_missing_geometry_member(
    tmp_path: Path, geometry_files: list[InputFile], member: str
) -> None:
    assets = build_assets(geometry_files, GEOMETRY_READERS, project_root=tmp_path)
    reader = next(
        a for a in assets if a.key.path == ["staging", "geometry", "2020", "ent"]
    )
    path = tmp_path / "01_fixture.zip"
    path.write_bytes(archive({member: b"wrong member"}))
    paths = {f"{state:02d}": path for state in range(1, 33)}
    with pytest.raises(DataSourceError, match=r"01_fixture/01ent\.shp"):
        reader(paths)


def materialize_archive(
    tmp_path: Path, dataset: str, blob: str, data: bytes
) -> dict[str, gpd.GeoDataFrame]:
    files = tuple(file for file in load_manifest() if file.dataset == dataset)
    source, *readers = build_assets(files, READERS, project_root=tmp_path)
    assert source.key.path == ["input", *files[0].identity]
    assert source.group_names_by_key[source.key] == f"input/{dataset}"
    assert not (tmp_path / "data").exists()
    azure = FakeAzure({blob: data})
    result = dg.materialize(
        [source, *readers],
        resources={"azure_blob_storage": azure, "postgres_manager": dg.mem_io_manager},
    )
    path = result.output_for_node(source.op.name)
    assert path.is_absolute()
    assert path == tmp_path / "data" / blob
    assert azure.downloads == [blob]
    frames = {}
    for reader in readers:
        argument = f"{dataset}_zip"
        assert reader.keys_by_input_name == {argument: source.key}
        assert reader.op.input_def_named(argument).dagster_type.typing_type is Path
        assert reader.get_io_manager_key_for_asset_key(reader.key) == "postgres_manager"
        metadata = reader.metadata_by_key[reader.key]
        assert metadata["schema"] == "staging"
        assert metadata["table"] == f"{dataset}_{reader.key.path[-1]}_prepared"
        frame = result.output_for_node(reader.op.name)
        assert frame.crs.to_epsg() == 6372
        assert frame.geometry.is_valid.all()
        frames[reader.key.to_user_string()] = frame
    return frames


def test_mesh_layers_and_separate_level_10(tmp_path: Path) -> None:
    path = tmp_path / "grids.zip"
    members = {}
    for stem, levels in [
        ("malla_niveles_4_al_9_continental_e_islas", range(4, 10)),
        ("malla_nivel10", [10]),
    ]:
        package = tmp_path / f"{stem}.gpkg"
        for level in levels:
            frame = gpd.GeoDataFrame({"id": [level]}, geometry=[POLYGON], crs=4326)
            frame.to_file(package, layer=f"n{level}" if level < 10 else "grid")
        member = f"{stem}_gpkg/conjunto_de_datos/{package.name}"
        members[f"{stem}_gpk.zip"] = archive({member: package.read_bytes()})
    path.write_bytes(archive(members))
    frames = materialize_archive(
        tmp_path, "mesh", "input/889463868842_gpk.zip", path.read_bytes()
    )
    assert {key: frame["id"].tolist() for key, frame in frames.items()} == {
        f"staging/mesh/level_{level}": [level] for level in range(4, 10)
    }
    output = read_frame(mesh_factory(10), path, "mesh_level_10_prepared")
    assert output["id"].tolist() == [10]


def test_metropolitan_boundaries(tmp_path: Path) -> None:
    data = archive(shapefile(tmp_path, "zones", CVE_MET=["001"]))
    frames = materialize_archive(
        tmp_path, "metropoli", "input/metropolis_2020.zip", data
    )
    assert list(frames) == ["staging/metropoli/2020"]
    assert frames["staging/metropoli/2020"]["cve_met"].tolist() == ["001"]


def test_missing_archive_members(tmp_path: Path) -> None:
    path = tmp_path / "incomplete.zip"
    path.write_bytes(archive({"unrelated.txt": b"wrong member"}))
    with pytest.raises(KeyError, match=r"mgau2000\.zip"):
        geometry_2000_ageb(path)
    with pytest.raises(FileNotFoundError, match=r"mge2010v5_0\.zip"):
        geometry_2010_assets[0](path)
    with pytest.raises(FileNotFoundError, match=r"malla_nivel10_gpk\.zip"):
        mesh_factory(10)(path)
