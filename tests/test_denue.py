import datetime as dt
from pathlib import Path
from unittest.mock import call, patch
from zipfile import BadZipFile, ZipFile

import geopandas as gpd
import pytest
import yaml
from pyogrio.errors import FeatureError
from shapely.geometry import Point

import dagster as dg
from census_processing.defs.assets.denue import (
    process_denue_path,
    read_df_fallback,
)
from census_processing.defs.assets.education.reconciliation.denue import (
    DENUE_SQL,
    PREFERRED,
)
from census_processing.ingestion.builder import build_assets
from census_processing.ingestion.denue import READERS
from census_processing.input_manifest import DEFAULT_MANIFEST, load_manifest
from tests.azure_helpers import FakeAzure
from tests.sql_helpers import DBT, render_sql, source_relation, sqlite_database

PUBLISHED_EDITIONS = ("2020_11", "2021_11", "2022_11", "2023_11", "2024_11", "2025_05")


@pytest.fixture
def establishments() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        {
            "ID": [562284, 123456],
            "CLEE": ["08028611112", "08037611112"],
            "NOM_ESTAB": ["Escuela A", "Escuela B"],
            "CODIGO_ACT": ["611112", "611112"],
            "NOM_VIAL": ["Reforma", "Reforma"],
            "NUMERO_EXT": ["42", "55"],
            "CVE_ENT": ["08", "08"],
            "ENTIDAD": ["Chihuahua", "Chihuahua"],
            "CVE_MUN": ["037", "028"],
            "MUNICIPIO": ["Juárez", "Guadalupe"],
            "CVE_LOC": ["0001", "0001"],
            "LOCALIDAD": ["Juárez", "Guadalupe"],
            "AGEB": ["0001", "0002"],
            "MANZANA": ["001", "002"],
            "LATITUD": [31.7, 31.3],
            "LONGITUD": [-106.4, -106.1],
            "FECHA_ALTA": ["2014-12", "2015 01"],
        },
        geometry=[Point(-106.4, 31.7), Point(-106.1, 31.3)],
        crs=4326,
    )


def _write_sector(archive: Path, source: gpd.GeoDataFrame, wrapper: str = "") -> None:
    root = archive.with_suffix("")
    folder = root / wrapper / "conjunto_de_datos"
    folder.mkdir(parents=True)
    source.to_file(folder / "denue.shp", encoding="UTF-8")
    with ZipFile(archive, "w") as zipped:
        for path in folder.iterdir():
            zipped.write(path, path.relative_to(root))


def test_raw_codes_determine_municipality(
    tmp_path: Path, establishments: gpd.GeoDataFrame
) -> None:
    source = establishments
    archive = tmp_path / "denue.zip"
    _write_sector(archive, source)

    prepared = process_denue_path(archive)
    assert isinstance(prepared, gpd.GeoDataFrame)
    assert len(prepared) == len(source)
    assert prepared.crs is not None
    assert prepared.crs.to_epsg() == 6372
    assert prepared.geometry.equals(source.to_crs(6372).geometry)
    assert prepared["fecha_alta"].tolist() == [
        dt.date(2014, 12, 1),
        dt.date(2015, 1, 1),
    ]
    selected = prepared.loc[
        (prepared["cve_ent"] == "08") & (prepared["cve_mun"] == "037")
    ]
    assert selected["id"].tolist() == [562284]
    assert selected.iloc[0].drop("geometry").to_dict() == {
        "id": 562284,
        "clee": "08028611112",
        "nom_estab": "Escuela A",
        "codigo_act": 611112,
        "nom_vial": "Reforma",
        "numero_ext": "42",
        "cve_ent": "08",
        "entidad": "Chihuahua",
        "cve_mun": "037",
        "municipio": "Juárez",
        "cve_loc": "0001",
        "localidad": "Juárez",
        "fecha_alta": dt.date(2014, 12, 1),
    }


def test_denue_graph(tmp_path: Path) -> None:
    files = [f for f in load_manifest() if f.dataset == "denue"]
    assets = {
        asset.key.to_user_string(): asset
        for asset in build_assets(files, READERS, project_root=tmp_path)
    }
    assert not (tmp_path / "data").exists()
    editions = {f.edition for f in files}
    assert set(PUBLISHED_EDITIONS) <= editions
    assert len(files) == 25 * len(editions)
    assert len(assets) == len(files) + 2 * len(editions)
    for edition in editions:
        assert edition is not None
        collection = assets[f"collection/denue/{edition}"]
        staging = assets[f"staging/denue/{edition}"]
        inputs = [f for f in files if f.edition == edition]
        assert len(inputs) == 25
        dependencies = set(collection.dependency_keys)
        assert len(dependencies) == 25
        for file in inputs:
            assert file.member is not None
            if edition in PUBLISHED_EDITIONS:
                suffix = "" if edition == "2025_05" else f"_11{edition[2:4]}"
                filename = f"denue_00_{file.member}{suffix}_shp.zip"
                assert file.blob == f"input/denue/{edition}/{filename}"
            key = f"input/denue/{edition}/{file.member.replace('-', '_')}"
            assert assets[key].key in dependencies
        assert staging.keys_by_input_name == {"paths": collection.key}
        metadata = staging.metadata_by_key[staging.key]
        assert metadata["schema"] == "staging"
        assert metadata["table"] == f"denue_{edition}_prepared"
        assert (
            staging.get_io_manager_key_for_asset_key(staging.key) == "postgres_manager"
        )


def test_new_edition_only_reaches_staging(tmp_path: Path) -> None:
    manifest = tmp_path / "inputs.toml"
    manifest.write_text(
        DEFAULT_MANIFEST.read_text()
        + """
[datasets.denue.editions.2099_11]
directory = "denue/2099_11"
members = "denue_sectors"
filename = "denue_00_{member}_1199_shp.zip"
"""
    )
    files = [f for f in load_manifest(manifest) if f.dataset == "denue"]
    assets = build_assets(files, READERS, project_root=tmp_path, manifest_path=manifest)
    dg.Definitions.validate_loadable(
        dg.Definitions(
            assets=assets,
            resources={
                "azure_blob_storage": FakeAzure({}),
                "postgres_manager": dg.mem_io_manager,
            },
        )
    )
    keys = {a.key.to_user_string() for a in assets}
    assert len(keys) == 27 * len({f.edition for f in files})
    assert "input/denue/2099_11/31_33" in keys
    assert "collection/denue/2099_11" in keys
    assert "staging/denue/2099_11" in keys
    assert "denue/2099_11" not in keys
    assert "denue_2099_11" not in (DBT / "models/sources.yml").read_text()
    assert not (DBT / "models/denue/2099/11/denue_2099_11.sql").exists()
    assert PREFERRED == {"I2425": "2024_11", "I2526": "2025_05"}
    assert "2099_11" not in DENUE_SQL


@pytest.mark.parametrize(
    ("original", "replacement", "error"),
    [
        ('"72_1", "72_2"', '"72_1"', r"missing \['72_2'\]"),
        ('"72_1", "72_2"', '"72_1", "72_2", "72_3"', r"unexpected \['72_3'\]"),
        ('"31-33"', '"31-33", "31_33"', "duplicate key.*31-33.*31_33"),
        ("2020_11", "2020_13", "YYYY_MM.*2020_13"),
        ("1120_shp.zip", "1120.csv", "expected ZIP.*1120.csv"),
    ],
)
def test_denue_invalid_manifest(
    tmp_path: Path, original: str, replacement: str, error: str
) -> None:
    manifest = tmp_path / "invalid.toml"
    manifest.write_text(DEFAULT_MANIFEST.read_text().replace(original, replacement))
    files = [f for f in load_manifest(manifest) if f.dataset == "denue"]
    with pytest.raises(ValueError, match=rf"invalid.toml.*{error}"):
        build_assets(files, READERS, project_root=tmp_path, manifest_path=manifest)


@pytest.mark.parametrize("edition", PUBLISHED_EDITIONS)
def test_denue_release(
    tmp_path: Path, establishments: gpd.GeoDataFrame, edition: str
) -> None:
    files = [
        f for f in load_manifest() if f.dataset == "denue" and f.edition == edition
    ]
    assets = build_assets(files, READERS, project_root=tmp_path)
    collection, staging = assets[-2:]
    first = tmp_path / "standard.zip"
    second = tmp_path / "sector54.zip"
    wrapper = "denue_00_54_1120_shp" if edition == "2020_11" else ""
    _write_sector(first, establishments)
    _write_sector(second, establishments.iloc[::-1], wrapper)
    standard, sector54 = first.read_bytes(), second.read_bytes()
    azure = FakeAzure(
        {f.blob: sector54 if f.member == "54" else standard for f in files}
    )
    extra = tmp_path / f"data/input/denue/{edition}/extra.zip"
    extra.parent.mkdir(parents=True)
    extra.write_bytes(b"undeclared archive")
    result = dg.materialize(
        assets,
        resources={"azure_blob_storage": azure, "postgres_manager": dg.mem_io_manager},
    )
    paths = result.output_for_node(collection.op.name)
    assert list(paths.items()) == [(f.member, tmp_path / f.destination) for f in files]
    mapped = result.output_for_node(f"{staging.node_def.name}.process_denue_path")
    assert set(mapped) == {member.replace("-", "_") for member in paths}
    assert {"31_33", "72_1", "72_2"} <= set(mapped)
    assert mapped["54"]["id"].tolist() == [123456, 562284]
    combined = result.output_for_node(staging.node_def.name)
    assert combined["id"].tolist() == [
        value
        for f in files
        for value in ([123456, 562284] if f.member == "54" else [562284, 123456])
    ]
    assert combined.crs.to_epsg() == 6372


def test_denue_rejects_missing_sector(tmp_path: Path) -> None:
    files = [
        f for f in load_manifest() if f.dataset == "denue" and f.edition == "2025_05"
    ]
    assets = build_assets(files, READERS, project_root=tmp_path)
    azure = FakeAzure({f.blob: b"fixture" for f in files if f.member != "54"})
    result = dg.materialize(
        assets,
        resources={"azure_blob_storage": azure, "postgres_manager": dg.mem_io_manager},
        raise_on_error=False,
    )
    assert not result.success
    assert {event.asset_key for event in result.get_asset_materialization_events()} == {
        asset.key
        for asset in assets
        if asset.key.path[0] == "input" and asset.key.path[-1] != "54"
    }


def test_denue_rejects_stale_collection(tmp_path: Path) -> None:
    files = [
        f for f in load_manifest() if f.dataset == "denue" and f.edition == "2025_05"
    ]
    assets = build_assets(files, READERS, project_root=tmp_path)
    collection, staging = assets[-2:]

    @dg.asset(key=collection.key)
    def stale() -> dict[str, Path]:
        return {"unknown": tmp_path / "missing.zip"}

    with pytest.raises(ValueError, match=r"missing .*unexpected \['unknown'\]"):
        dg.materialize(
            [stale, staging], resources={"postgres_manager": dg.mem_io_manager}
        )


def test_denue_rejects_invalid_archive(tmp_path: Path) -> None:
    bad = tmp_path / "bad.zip"
    bad.write_bytes(b"invalid")
    with pytest.raises(BadZipFile):
        process_denue_path(bad)


def test_denue_retries_feature_errors_with_fiona(
    tmp_path: Path, establishments: gpd.GeoDataFrame
) -> None:
    with patch.object(
        gpd, "read_file", side_effect=[FeatureError(), establishments]
    ) as read:
        assert read_df_fallback(tmp_path) is establishments
    assert read.call_args_list == [call(tmp_path), call(tmp_path, engine="fiona")]


@pytest.mark.parametrize("edition", PUBLISHED_EDITIONS)
def test_denue_contract_and_assets(edition: str) -> None:
    folder = DBT / "models/denue" / edition.replace("_", "/")
    (model,) = yaml.safe_load((folder / "schema.yml").read_text())["models"]
    project = yaml.safe_load((DBT / "dbt_project.yml").read_text())
    default = project["models"]["census_processing"]["+contract"]
    assert model["config"].get("contract", default)["enforced"] is True
    assert model["name"] == f"denue_{edition}"
    assert model["config"]["meta"]["dagster"]["asset_key"] == ["denue", edition]
    columns = {c["name"]: c["data_type"] for c in model["columns"]}
    for field in ("cve_ent", "entidad", "cve_mun", "municipio", "cve_loc", "localidad"):
        assert columns[field] == "text"
    assert ("clee" in columns) == (edition != "2020_11")
    sql = (folder / f"denue_{edition}.sql").read_text().split("}}", 1)[1]
    table = source_relation("census_staging", f"denue_{edition}_prepared")
    with sqlite_database() as connection:
        connection.execute("attach database ':memory:' as staging")
        connection.execute(
            f"create view {table} (id, cve_ent, cve_mun, cve_loc) as "
            "values (1, '08', '037', '0001'), (2, '08', '028', '0001')"
        )
        assert connection.execute(render_sql(sql)).fetchall() == [
            (1, "08", "037", "0001"),
            (2, "08", "028", "0001"),
        ]
