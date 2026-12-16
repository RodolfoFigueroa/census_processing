from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import geopandas as gpd
import pytest
import yaml
from shapely import LineString, Point

import dagster as dg
from census_processing.defs.assets.education.imip import imip_prepared
from census_processing.readers import imip

ROOT = Path(__file__).resolve().parents[1]


def test_staging_dependencies_and_dbt_source() -> None:
    asset = imip_prepared
    assert asset.key.path == ["staging", "education", "imip"]
    assert asset.is_materializable
    assert asset.keys_by_input_name == {
        level: dg.AssetKey(["input", "imip", level])
        for level in ("preescolar", "primaria", "secundaria")
    }
    assert asset.get_io_manager_key_for_asset_key(asset.key) == "postgres_manager"
    metadata = asset.metadata_by_key[asset.key]
    sources = yaml.safe_load((ROOT / "dbt/models/sources.yml").read_text())["sources"]
    (source,) = (s for s in sources if s["name"] == "census_staging")
    assert metadata["schema"] == source["schema"] == "staging"
    (table,) = (t for t in source["tables"] if t["name"] == metadata["table"])
    assert table["config"]["meta"]["dagster"]["asset_key"] == asset.key.path


def _archive(tmp_path: Path, layer: str, issue: str = "") -> bytes:
    point = Point(350000, 3500000)
    geometry = [point] * 3
    if issue == "line":
        geometry = [LineString([(1, 2), (2, 3)])] * 3
    frame = gpd.GeoDataFrame(
        {
            "ID": [41, 42, 43],
            "CLAVE": "08TEST0001",
            "NOMBRE": "Escuela García",
            "DIRECCION": "Calle 1",
            "MODALIDAD": "GENERAL",
            "Turno": ["MATUTINO", "MATUTINO", "UNITARIA"],
            "TALUMNOS": [15, 25, 10],
        },
        geometry=geometry,
        crs=4326 if issue == "crs" else 32613,
    )
    if issue == "null":
        frame.loc[0, "geometry"] = None
    if issue == "fields":
        del frame["CLAVE"]
    frame.to_file(tmp_path / f"{layer}.shp", encoding="UTF-8")
    data = BytesIO()
    with ZipFile(data, "w") as archive:
        for member in tmp_path.glob(f"{layer}.*"):
            if member.suffix == issue:
                continue
            content = member.read_bytes()
            if issue == "encoding" and member.suffix == ".cpg":
                content = b"LATIN1"
            if issue == "invalid_text" and member.suffix == ".dbf":
                content = content.replace(b"Escuela", b"\xffscuela")
            archive.writestr(member.name, content)
        if issue == "extra":
            archive.writestr("extra.shp", b"unexpected")
    return data.getvalue()


@pytest.fixture
def maps(tmp_path: Path) -> dict[str, Path]:
    paths = {}
    for level, layer in (
        ("secundaria", "Secundarias_2025-2026"),
        ("primaria", "Primarias_2025-2026"),
        ("preescolar", "Preescolar_2025-2026"),
    ):
        path = tmp_path / level / "points.zip"
        path.parent.mkdir()
        path.write_bytes(_archive(tmp_path, layer))
        paths[level] = path
    return paths


def test_stages_all_layers_and_preserves_review_evidence(maps: dict[str, Path]) -> None:
    frame = imip_prepared(**maps)
    assert isinstance(frame, gpd.GeoDataFrame)
    assert frame.crs is not None
    assert frame.crs.to_epsg() == 6372
    assert set(frame["nivel"]) == {"PREESCOLAR", "PRIMARIA", "SECUNDARIA"}
    assert set(frame["edition"]) == {"2025-2026"}
    assert set(frame["layer"]) == {
        "Preescolar_2025-2026",
        "Primarias_2025-2026",
        "Secundarias_2025-2026",
    }
    for _, rows in frame.groupby("nivel"):
        assert rows["source_record"].tolist() == [1, 2, 3]
        assert rows["id"].tolist() == [41, 42, 43]
        assert rows["talumnos"].tolist() == [15, 25, 10]
        assert rows["turno"].tolist() == ["MATUTINO", "MATUTINO", "UNITARIA"]
        assert rows["unknown_shift"].tolist() == [False, False, True]
        assert rows["ambiguous_triple"].tolist() == [True, True, False]
    assert set(frame["clave"]) == {"08TEST0001"}
    assert set(frame["nombre"]) == {"Escuela García"}
    assert set(frame["direccion"]) == {"Calle 1"}
    assert set(frame["modalidad"]) == {"GENERAL"}
    assert "insc_t" not in frame
    point = frame.geometry.iloc[0]
    assert point.x == pytest.approx(2063360.800, abs=0.01)
    assert point.y == pytest.approx(2179814.270, abs=0.01)


def test_missing_and_corrupt_archives_fail_before_output(maps: dict[str, Path]) -> None:
    path = maps["secundaria"]
    path.unlink()
    with pytest.raises(FileNotFoundError, match=r"points\.zip"):
        imip_prepared(**maps)
    path.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match=r"points\.zip: File is not a zip file"):
        imip_prepared(**maps)


def test_mixed_editions_fail_before_output(
    maps: dict[str, Path], tmp_path: Path
) -> None:
    maps["primaria"].write_bytes(_archive(tmp_path, "Primarias_2024-2025"))
    with pytest.raises(ValueError, match="Mixed IMIP"):
        imip_prepared(**maps)


@pytest.mark.parametrize("layer", ["Primarias", "Secundarias_2025-2026"])
def test_invalid_layer_name(tmp_path: Path, layer: str) -> None:
    with pytest.raises(ValueError, match="Unexpected primaria layer name"):
        imip._read_points(_archive(tmp_path, layer), "primaria")


@pytest.mark.parametrize(
    ("issue", "message"),
    [
        (".prj", "Primarias_2025-2026.prj"),
        (".shx", "Primarias_2025-2026.shx"),
        (".dbf", "Primarias_2025-2026.dbf"),
        (".cpg", "Primarias_2025-2026.cpg"),
        ("encoding", "UTF-8"),
        ("invalid_text", "utf-8"),
        ("extra", "one shapefile"),
        ("fields", "CLAVE"),
        ("line", "valid Points"),
        ("null", "valid Points"),
        ("crs", "EPSG:32613"),
    ],
)
def test_invalid_layer(tmp_path: Path, issue: str, message: str) -> None:
    data = _archive(tmp_path, "Primarias_2025-2026", issue)
    with pytest.raises(ValueError, match=message):
        imip._read_points(data, "primaria")
