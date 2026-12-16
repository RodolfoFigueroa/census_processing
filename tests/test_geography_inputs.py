from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import geopandas as gpd
import pytest
from shapely.geometry import box

import dagster as dg
from census_processing.defs.assets.geometry.geometry_2000.ageb import geometry_2000_ageb
from census_processing.defs.assets.geometry.geometry_2010 import geometry_2010_assets
from census_processing.defs.assets.geometry.geometry_2020 import geometry_2020_assets
from census_processing.defs.assets.mesh import mesh_factory, meshes
from census_processing.defs.assets.metropoli import load_metropoli_df
from tests.azure_helpers import FakeAzure, input_assets

POLYGON = box(-100, 20, -99, 21)


@pytest.mark.parametrize(
    ("component", "key", "selector", "binding"),
    [
        (
            "census/2000",
            "input/2000/geometry/ageb",
            "input/2000/702825292843_s.zip",
            ("geometry_zip", [geometry_2000_ageb]),
        ),
        (
            "census/2010",
            "input/2010/geometry",
            "input/2010/702825292812_s.zip",
            ("geometry_zip", geometry_2010_assets),
        ),
        (
            "census/2020",
            "input/2020/geometry",
            "input/2020/geom/",
            ("geometry_dir", geometry_2020_assets),
        ),
        (
            "mesh",
            "input/mesh",
            "input/889463868842_gpk.zip",
            ("mesh_zip", [*meshes, mesh_factory(10)]),
        ),
        (
            "metropoli",
            "input/metropoli_2020",
            "input/metropolis_2020.zip",
            ("metropoli_zip", [load_metropoli_df]),
        ),
    ],
)
def test_geography_materialization(
    tmp_path: Path,
    component: str,
    key: str,
    selector: str,
    binding: tuple[str, list[dg.AssetsDefinition]],
) -> None:
    source = input_assets(tmp_path, component)[key]
    assert (
        source.group_names_by_key[source.key] == f"input/{component.rsplit('/', 1)[-1]}"
    )
    argument, readers = binding
    for reader in readers:
        assert reader.keys_by_input_name == {argument: source.key}
        assert reader.op.input_def_named(argument).dagster_type.typing_type is Path
        assert reader.get_io_manager_key_for_asset_key(reader.key) == "postgres_manager"

    blob = selector + "01_example.zip" if selector.endswith("/") else selector
    result = dg.materialize(
        [source], resources={"azure_blob_storage": FakeAzure({blob: b"fixture"})}
    )
    assert result.output_for_node(source.op.name) == tmp_path / "data" / selector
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


def read_frame(reader: dg.AssetsDefinition, path: Path, table: str) -> gpd.GeoDataFrame:
    metadata = reader.metadata_by_key[reader.key]
    assert (metadata["schema"], metadata["table"]) == ("staging", table)
    frame = reader(path)
    assert isinstance(frame, gpd.GeoDataFrame)
    assert frame.crs is not None
    assert frame.crs.to_epsg() == 6372
    assert frame.geometry.is_valid.all()
    return frame


def test_ageb_2000_nested_archive(tmp_path: Path) -> None:
    path = tmp_path / "boundaries.zip"
    inner = archive(shapefile(tmp_path, "ageb", CLVAGB=["01-002-0003-004A"]))
    path.write_bytes(archive({"mgau2000.zip": inner}))
    frame = read_frame(geometry_2000_ageb, path, "geometry_2000_ageb_prepared")
    assert frame.columns.tolist() == ["cvegeo", "geometry"]
    assert frame["cvegeo"].tolist() == ["010020003004A"]


def test_geometry_2010_levels(tmp_path: Path) -> None:
    path = tmp_path / "historical.zip"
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


def test_geometry_2020_state_archives(tmp_path: Path) -> None:
    directory = tmp_path / "states"
    directory.mkdir()
    levels = {
        "ent": ("ent", ""),
        "mun": ("mun", "002"),
        "loc": ("l", "0020003"),
        "ageb": ("a", "0020003004A"),
        "mza": ("m", "0020003004A005"),
    }
    for state in range(1, 33):
        stem = f"{state:02d}_example"
        with ZipFile(directory / f"{stem}.zip", "w") as zf:
            for suffix, code in levels.values():
                fields = {"CVEGEO": [f"{state:02d}{code}"]}
                if suffix == "m":
                    fields["CVEGEO"].append(f"{state:02d}0020003004A006")
                    fields["AMBITO"] = ["Urbana", "Rural"]
                files = shapefile(tmp_path, f"{state:02d}{suffix}", **fields)
                for name, data in files.items():
                    zf.writestr(f"{stem}/{name}", data)
    readers = {asset.key.path[-1]: asset for asset in geometry_2020_assets}
    assert readers.keys() == levels.keys()
    for level, reader in readers.items():
        frame = read_frame(reader, directory, f"geometry_2020_{level}_prepared")
        assert frame.columns.tolist() == ["cvegeo", "geometry"]
        assert frame["cvegeo"].tolist() == [
            f"{state:02d}{levels[level][1]}" for state in range(1, 33)
        ]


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
    for level, reader in zip(range(4, 11), [*meshes, mesh_factory(10)], strict=True):
        assert reader.key.path == ["staging", "mesh", f"level_{level}"]
        output = read_frame(reader, path, f"mesh_level_{level}_prepared")
        assert output["id"].tolist() == [level]


def test_metropolitan_boundaries(tmp_path: Path) -> None:
    path = tmp_path / "zones.zip"
    path.write_bytes(archive(shapefile(tmp_path, "zones", CVE_MET=["001"])))
    frame = read_frame(load_metropoli_df, path, "metropoli_2020_prepared")
    assert frame["cve_met"].tolist() == ["001"]

    source = input_assets(tmp_path, "metropoli")["input/metropoli_2020"]
    result = dg.materialize(
        [source, load_metropoli_df],
        resources={
            "azure_blob_storage": FakeAzure(
                {"input/metropolis_2020.zip": path.read_bytes()}
            ),
            "postgres_manager": dg.mem_io_manager,
        },
    )
    assert result.output_for_node(load_metropoli_df.op.name).equals(frame)


def test_missing_archive_members(tmp_path: Path) -> None:
    path = tmp_path / "incomplete.zip"
    path.write_bytes(archive({"unrelated.txt": b"wrong member"}))
    with pytest.raises(KeyError, match=r"mgau2000\.zip"):
        geometry_2000_ageb(path)
    with pytest.raises(FileNotFoundError, match=r"mge2010v5_0\.zip"):
        geometry_2010_assets[0](path)
    with pytest.raises(FileNotFoundError, match="01_"):
        geometry_2020_assets[0](tmp_path)
    with pytest.raises(FileNotFoundError, match=r"malla_nivel10_gpk\.zip"):
        mesh_factory(10)(path)
