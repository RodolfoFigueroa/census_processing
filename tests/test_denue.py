from __future__ import annotations

import datetime as dt
from typing import TYPE_CHECKING
from zipfile import ZipFile

import geopandas as gpd
import pytest
import yaml
from shapely.geometry import Point

from census_processing.defs.assets.denue import denue_assets, process_denue_path
from tests.sql_helpers import DBT, render_sql, source_relation, sqlite_database

if TYPE_CHECKING:
    from pathlib import Path

EDITIONS = ("2020_11", "2021_11", "2022_11", "2023_11", "2024_11", "2025_05")


def test_raw_codes_determine_municipality(tmp_path: Path) -> None:
    source = gpd.GeoDataFrame(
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
    folder = tmp_path / "conjunto_de_datos"
    folder.mkdir()
    source.to_file(folder / "denue.shp", encoding="UTF-8")
    archive = tmp_path / "denue.zip"
    with ZipFile(archive, "w") as zipped:
        for path in folder.iterdir():
            zipped.write(path, path.relative_to(tmp_path))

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


@pytest.mark.parametrize("edition", EDITIONS)
def test_denue_contract_and_assets(edition: str) -> None:
    folder = DBT / "models/denue" / edition.replace("_", "/")
    (model,) = yaml.safe_load((folder / "schema.yml").read_text())["models"]
    project = yaml.safe_load((DBT / "dbt_project.yml").read_text())
    default = project["models"]["census_processing"]["+contract"]
    assert model["config"].get("contract", default)["enforced"] is True
    assert model["name"] == f"denue_{edition}"
    assert model["config"]["meta"]["dagster"]["asset_key"] == ["denue", edition]
    assert ["staging", "denue", edition] in [asset.key.path for asset in denue_assets]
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
