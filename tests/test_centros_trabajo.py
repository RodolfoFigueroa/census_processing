import logging
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pytest
import yaml

import dagster as dg
from census_processing.defs.assets.education.centros_trabajo import (
    sep_centros_trabajo_prepared,
)
from census_processing.readers.centros_trabajo import read_catalogue
from tests.centros_trabajo_helpers import FIELDS, HEADERS, RAW_FIELDS, write_catalogue
from tests.sql_helpers import DBT


def test_staging_preserves_cct_and_physical_location(tmp_path: Path) -> None:
    row = {
        "cv_cct": "01ABC1234",
        "c_administrativa": "AGUASCALIENTES",
        "c_nombre": '  Colegio "Peña",\nMéxico ',
        "inmueble_cv_codigo_postal": "123",
        "inmueble_n_extnum": "0",
        "inmueble_c_nom_loc": "NA",
        "inmueble_c_nom_mun": "",
        "tiponivelsub_c_servicion2": "INICIAL",
        "longitud": "-99.123456789000",
        "latitud": "19.43260800",
        "c_turno_1": "VESPERTINO",
        "c_turno_2": "MATUTINO",
        "c_turno_3": "NOCTURNO",
    }
    earlier = row | {
        "cv_administrativa": "01",
        "inmueble_cv_ent": "14",
        "c_estatus": "INACTIVO",
        "f_fundacion": "-123",
        "alta_sistema": "03/04/05",
        "inmueble_cv_mun": "999",
        "inmueble_cv_loc": "0001",
    }
    first = write_catalogue(tmp_path, 2024, [earlier], header=RAW_FIELDS[::-1])
    later = row | {"c_nombre": "Oficina", "latitud": ""}
    header = list(reversed(HEADERS[2025]))
    assert len(header) == 38
    assert {
        name: canonical
        for name, canonical in HEADERS[2025].items()
        if name.lower() != canonical
    } == {
        "INMUEBLE_LATITUD": "latitud",
        "INMUEBLE_LONGITUD": "longitud",
        "C_TURNO_01": "c_turno_1",
        "C_TURNO_02": "c_turno_2",
        "C_TURNO_03": "c_turno_3",
    }
    second = write_catalogue(tmp_path, 2025, [later], header=header)
    frame = sep_centros_trabajo_prepared(catalogue_2025=second, catalogue_2024=first)
    assert isinstance(frame, gpd.GeoDataFrame)
    reordered = sep_centros_trabajo_prepared(
        catalogue_2024=first, catalogue_2025=second
    )
    assert isinstance(reordered, gpd.GeoDataFrame)
    pd.testing.assert_frame_equal(frame, reordered)
    assert frame.shape == (2, 81)
    assert {"c_administrativa", "cv_administrativa", "cve_ent"}.isdisjoint(
        frame.columns
    )
    assert {"latitud", "longitud", "inmueble_latitud", "inmueble_longitud"}.isdisjoint(
        frame.columns
    )
    assert frame.columns.tolist() == [*reversed(FIELDS), "catalogue_year", "geometry"]
    assert frame.dtypes.astype(str).tolist() == ["string"] * 79 + ["int32", "geometry"]
    assert frame["catalogue_year"].tolist() == [2024, 2025]
    assert frame["cv_cct"].tolist() == ["01ABC1234", "01ABC1234"]
    assert frame.loc[0, "inmueble_cv_ent"] == "14"
    for i, values in enumerate([earlier, later]):
        expected = {k: v for k, v in values.items() if k in FIELDS}
        assert frame.loc[i, list(expected)].to_dict() == expected
    absent = set(FIELDS) - set(HEADERS[2025].values())
    assert len(absent) == 44
    assert earlier.keys() - row.keys() - {"cv_administrativa"} <= absent
    assert frame.loc[1, list(absent)].isna().all()
    assert frame.geometry.isna().tolist() == [False, True]


@pytest.mark.parametrize(
    ("header", "problem"),
    [
        (RAW_FIELDS[1:], "missing.*cv_cct"),
        ((*RAW_FIELDS, "unknown"), "unexpected.*84"),
        ((*RAW_FIELDS, "cv_cct"), "duplicate.*cv_cct"),
        ((*RAW_FIELDS, "CV_CCT"), "colliding.*cv_cct"),
    ],
)
def test_invalid_header(tmp_path: Path, header: tuple[str, ...], problem: str) -> None:
    path = write_catalogue(tmp_path, 2024, [{}], header=header)
    with pytest.raises(ValueError, match=problem):
        read_catalogue(path, 2024)


def test_colliding_coordinate_alias(tmp_path: Path) -> None:
    header = [*HEADERS[2025], "LATITUD"]
    path = write_catalogue(tmp_path, 2025, [{}], header=header)
    with pytest.raises(ValueError, match=r"colliding.*latitud"):
        read_catalogue(path, 2025)


def test_later_fields_must_exist_in_earlier_layout(tmp_path: Path) -> None:
    first = write_catalogue(tmp_path, 2024, [{}])
    header = [*HEADERS[2025]]
    header[header.index("C_NOMBRE")] = "UNKNOWN"
    second = write_catalogue(tmp_path, 2025, [{}], header=header)
    with pytest.raises(ValueError, match=r"unexpected.*unknown"):
        sep_centros_trabajo_prepared(catalogue_2025=second, catalogue_2024=first)


def test_empty_edition_cannot_replace_a_complete_catalogue(tmp_path: Path) -> None:
    first = write_catalogue(tmp_path, 2024, [{}])
    second = write_catalogue(tmp_path, 2025, [])
    with pytest.raises(ValueError, match="empty catalogue"):
        sep_centros_trabajo_prepared(catalogue_2025=second, catalogue_2024=first)


@pytest.mark.parametrize("address", ["", "Otra calle"])
def test_duplicate_edition_key(tmp_path: Path, address: str) -> None:
    path = write_catalogue(
        tmp_path, 2025, [{}, {"inmueble_c_vialidad_principal": address}]
    )
    with pytest.raises(ValueError, match=r"duplicate.*2025.*01TEST0001"):
        read_catalogue(path, 2025)


def test_inclusive_bounds_and_shared_points(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    pairs = [
        ("-119", "14", 652862.329, 333330.141),
        ("-119", "33", 901500.686, 2421120.439),
        ("-86", "14", 4238947.841, 320828.009),
        ("-86", "33", 4004872.633, 2410301.186),
        ("-99.123456789", "19.432608", 2801183.318, 829078.828),
        ("-99.1234567890", "19.4326080", 2801183.318, 829078.828),
    ]
    rows = [
        {"cv_cct": str(i), "longitud": lon, "latitud": lat}
        for i, (lon, lat, _, _) in enumerate(pairs)
    ]
    first = write_catalogue(tmp_path, 2024, rows)
    second = write_catalogue(tmp_path, 2025, [{"longitud": ""}])
    with caplog.at_level(logging.INFO, logger="dagster.builtin"):
        frame = sep_centros_trabajo_prepared(
            catalogue_2025=second, catalogue_2024=first
        )
    assert isinstance(frame, gpd.GeoDataFrame)
    assert frame.crs == "EPSG:6372"
    assert "2 entries sharing points" in caplog.text
    for i, (_, _, x, y) in enumerate(pairs):
        point = frame.geometry.iloc[i]
        assert point.geom_type == "Point"
        assert (point.x, point.y) == pytest.approx((x, y), abs=0.001)
    assert pd.isna(frame.geometry.iloc[-1])


def test_invalid_pairs_remain_in_place(tmp_path: Path) -> None:
    invalid = ["", "NA", "NaN", "inf", "-inf", "0", "texto"]
    pairs = [
        *((x, "19") for x in [*invalid, "-119.000001", "-85.999999"]),
        ("-99", "19"),
        *(("-99", y) for y in [*invalid, "13.999999", "33.000001"]),
        ("19", "-99"),
    ]
    rows = [
        {"cv_cct": str(i), "longitud": lon, "latitud": lat}
        for i, (lon, lat) in enumerate(pairs)
    ]
    frame = read_catalogue(write_catalogue(tmp_path, 2025, rows), 2025)
    assert frame[["cv_cct", "longitud", "latitud"]].to_dict("records") == rows
    assert frame.geometry.notna().tolist() == [p == ("-99", "19") for p in pairs]


def test_catalogue_dependencies_and_source() -> None:
    asset = sep_centros_trabajo_prepared
    assert asset.key == dg.AssetKey(["staging", "education", "centros_trabajo"])
    assert asset.keys_by_input_name == {
        f"catalogue_{year}": dg.AssetKey(["input", "sep", "catalogue", year])
        for year in ("2024", "2025")
    }
    assert asset.get_io_manager_key_for_asset_key(asset.key) == "postgres_manager"
    metadata = asset.metadata_by_key[asset.key]
    assert metadata["table"] == "sep_centros_trabajo_prepared"
    sources = yaml.safe_load((DBT / "models/sources.yml").read_text())["sources"]
    source = next(s for s in sources if s["name"] == "census_staging")
    assert source["schema"] == metadata["schema"] == "staging"
    table = next(t for t in source["tables"] if t["name"] == metadata["table"])
    assert dg.AssetKey(table["config"]["meta"]["dagster"]["asset_key"]) == asset.key
