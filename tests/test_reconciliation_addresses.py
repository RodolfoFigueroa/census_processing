import math

import geopandas as gpd
import pandas as pd
import pytest
from shapely import Point, box, set_srid

from census_processing.defs.assets.education.reconciliation.addresses import (
    Address,
    compare_addresses,
    parse_address,
    screen_points,
)


def _sep(index: int, street: str | None) -> dict[str, object]:
    return {
        "clavecct": f"08DPR{index:04d}A",
        "periodo": "I2425",
        "nivel": "PRIMARIA",
        "turno": "01",
        "domicilio": street,
        "source": "sep",
        "paired": True,
        "candidate_id": f"sep_2024/{index}",
        "geometry": Point(100, 200),
    }


def _screen(rows: list[dict[str, object]], **thresholds: int) -> gpd.GeoDataFrame:
    frame = gpd.GeoDataFrame(rows, geometry="geometry", crs=6372)
    result = screen_points(frame, **thresholds)
    assert result.crs == 6372
    assert result.active_geometry_name == "geometry"
    assert result["candidate_id"].equals(frame["candidate_id"])
    return result


def _municipal(
    street: str,
    text: str,
    *,
    left: str | None = None,
    right: str | None = None,
    number: str | None = None,
) -> pd.Series:
    report = _sep(1, street)
    catalogue = report | {
        "inmueble_c_vialidad_principal": street,
        "inmueble_n_extnum": number,
        "inmueble_c_vialidad_izquierda": left,
        "inmueble_c_vialidad_derecha": right,
        "geometry": None,
    }
    municipal = report | {
        "candidate_id": "imip_2024/1",
        "source": "imip",
        "paired": False,
        "direccion": text,
    }
    return _screen([municipal, catalogue]).iloc[0]


def test_details_are_independent_and_nullable() -> None:
    base = parse_address("Av. Constitución Nte. 12-B Interior 5A")
    assert base == Address("CONSTITUCION NORTE", "AVENIDA", "12", "B", "5", "A")
    missing = compare_addresses(base, parse_address("Constitucion Norte S/N"))
    assert missing.pop("street") is True
    assert set(missing.values()) == {None}
    conflicts = compare_addresses(
        base, parse_address("Calle Constitución Sur 13C int 3B")
    )
    assert set(conflicts.values()) == {False}
    units = compare_addresses(parse_address("Sol int 2"), parse_address("Sol 2"))
    assert units["street"] is True
    assert units["interior"] is units["exterior"] is None
    assert parse_address("INT 12").exterior is None
    assert parse_address("CALLE SIN NOMBRE 12").street is None
    assert parse_address(pd.NA) == Address()


def test_structured_numbers_and_suffixes_survive_rejection() -> None:
    row = _sep(1, "Calle Sol 12B int 5A")
    entry = row | {
        "inmueble_c_vialidad_principal": "Sol",
        "inmueble_n_extnum": "012",
        "inmueble_c_extalf": "C",
        "inmueble_n_intnum": "5",
        "inmueble_c_intalf": "A",
        "geometry": None,
    }
    directory = row | {
        "source": "denue",
        "paired": False,
        "candidate_id": "denue_2025/123",
        "nom_vial": "SOL",
        "tipo_vial": "CALLE",
        "numero_ext": "0",
        "letra_ext": "S/N",
    }
    result = _screen([entry, directory])
    assert result.loc[0, "point_rejection"] == "missing"
    assert result.loc[0, "inmueble_c_extalf"] == "C"
    reading = result.iloc[0]["address_readings"][0]
    assert reading.report["exterior"] is reading.report["interior_suffix"] is True
    assert reading.report["exterior_suffix"] is False
    assert not reading.supported
    assert result.loc[1, "candidate_address"] == Address("SOL", "CALLE")


@pytest.mark.parametrize("street", ["De la Salud", "Calle 5", "16 de Septiembre"])
def test_leading_number_requires_support(street: str) -> None:
    address = f"3119 {street}"
    row = _municipal(street, address, number="3119")
    assert row["direccion"] == address
    assert row["report_address"].exterior is None
    assert row["candidate_address"].street == parse_address(street).street
    assert row["candidate_address"].exterior == "3119"
    assert row["interpretation_count"] == 1
    assert _municipal(street, address, number="0")["interpretation_count"] == 0


def test_competing_numbers_and_different_frontages_remain_visible() -> None:
    row = _municipal("Calle Soneto 156", "1071 Soneto 156", number="156")
    full, numbered, leading = row["address_readings"]
    assert full.principal.exterior == "156"
    assert numbered.principal.street == "1071 SONETO 156"
    assert leading.principal.street == "SONETO 156"
    assert leading.catalogue["exterior"] is False
    assert row["interpretation_count"] == 0
    row = _municipal("Paseo del Sur", "3322 Campo Grande", number="3322")
    leading = row["address_readings"][-1]
    assert leading.catalogue["exterior"] is True
    assert leading.report["street"] is False
    assert row["interpretation_count"] == 0


@pytest.mark.parametrize(
    ("text", "method"),
    [
        ("Bahía Blanca y Pino", "principal_first"),
        ("Pino esquina con Bahía Blanca", "principal_second"),
        ("Bahía Blanca esq. con Pino 12", "principal_first"),
        ("Calle Pino esq. Bahía Blanca", "principal_second"),
        ("Bahía Blanca 12 esquina Pino", "principal_first"),
    ],
)
def test_intersections(text: str, method: str) -> None:
    row = _municipal("Bahía Blanca", text, left="Calle Pino", right="Pino", number="12")
    assert row["interpretation_count"] == 1
    full = row["address_readings"][0]
    assert full.method == "full"
    assert full.report["street"] is False
    (match,) = [part for part in row["address_readings"] if part.supported]
    assert match.method == method
    assert match.cross.street == "PINO"
    assert match.cross_match is True


def test_distinguish_incomplete_ambiguous_and_unrelated_intersections() -> None:
    missing = _municipal("Sol", "Sol y Luna")
    split = missing["address_readings"][1]
    assert split.report["street"] is True
    assert split.cross_match is None
    assert missing["interpretation_count"] == 0
    wrong = _municipal("Sol", "Sol y Avenida Luna", left="Calle Luna")
    assert wrong["address_readings"][1].cross_match is False
    assert wrong["interpretation_count"] == 0
    ambiguous = _municipal(
        "Sol", "Sol y Luna y Sol", left="Luna y Sol", right="Sol y Luna"
    )
    assert ambiguous["interpretation_count"] == 2
    full = _municipal("Sol y Luna", "Sol y Luna")
    assert full["interpretation_count"] == 1
    assert full["address_readings"][0].supported


@pytest.mark.parametrize(
    ("count", "streets", "options", "reject"),
    [
        (9, 5, {}, False),
        (10, 4, {}, False),
        (10, 5, {}, True),
        (9, 5, {"min_ccts": 9}, True),
        (10, 4, {"min_addresses": 4}, True),
        (10, 5, {"min_addresses": 6}, False),
    ],
)
def test_cycle_thresholds(
    count: int, streets: int, options: dict[str, int], *, reject: bool
) -> None:
    addresses = ["Av. México Nte. 2", "Calle 5", "Calle 6", "Calle 7 12", "Calle 7 13"]
    rows = [_sep(i, addresses[i % streets]) for i in range(count)]
    rows += [rows[0] | {"turno": "02"}, _sep(12, "Calle Nueva") | {"periodo": "I2526"}]
    result = _screen(rows, **options)
    assert result.geometry.isna().eq(reject).all()


def test_shared_premises_with_variants_and_missing_details() -> None:
    texts = [
        "Blvd. Juárez 10A",
        "Bulevar JUAREZ #10-A",
        "BVD Juárez No. 10",
        "BOULEVARD Juarez EXT 10 INT 2",
        "Bvd Juárez Exterior 10 Interior 3",
        "Juárez 10",
        "Juárez S/N",
        None,
        "CALLE SIN NOMBRE",
        "DOMICILIO CONOCIDO",
    ]
    result = _screen([_sep(i, t) for i, t in enumerate(texts)], min_addresses=2)
    assert result.geometry.notna().all()
    assert result["point_rejection"].isna().all()


def test_partial_details_can_describe_the_same_building() -> None:
    rows = [
        _sep(i, street)
        for i, street in enumerate(["Calle Pino 12", "Av. Pino", "Pino 13", "Pino"])
    ]
    assert _screen(rows, min_ccts=4, min_addresses=3).geometry.notna().all()
    assert _screen(rows, min_ccts=4, min_addresses=2).geometry.isna().all()


def test_only_exact_paired_positions_count_and_rejection_is_global() -> None:
    rows = [_sep(i, f"Calle {i}") for i in range(10)]
    nearby = Point(math.nextafter(100, math.inf), 200)
    different = rows[9] | {"geometry": nearby}
    assert _screen([*rows[:9], different]).geometry.notna().all()
    rows.extend(
        [
            rows[0] | {"paired": False, "candidate_id": "sep_2025/0"},
            rows[0]
            | {
                "paired": False,
                "candidate_id": "imip_2024/1",
                "source": "imip",
                "direccion": "Calle 0",
            },
            rows[0]
            | {
                "paired": False,
                "candidate_id": "denue_2025/2",
                "source": "denue",
                "periodo": "I2526",
            },
            _sep(11, None) | {"geometry": nearby},
        ]
    )
    result = _screen(rows)
    rejected = result.iloc[:-1]
    assert rejected["point_rejection"].eq("placeholder").all()
    assert rejected.geometry.distance(nearby).isna().all()
    assert result.geometry.iloc[-1] == nearby
    assert result["original_geometry"].iloc[0] == Point(100, 200)
    assert result["original_geometry"].iloc[10:13].isna().all()
    assert result["interpretation_count"].iloc[11] == 1


def test_invalid_and_missing_positions() -> None:
    points = [None, Point(), box(0, 0, 1, 1), Point(1, math.inf)]
    result = _screen([_sep(i, None) | {"geometry": p} for i, p in enumerate(points)])
    assert result.geometry.isna().all()
    assert result["original_geometry"].isna().all()
    assert result["point_rejection"].tolist() == [
        "missing",
        "invalid",
        "invalid",
        "invalid",
    ]
    assert screen_points(result.iloc[:0]).empty


def test_embedded_srid_does_not_split_a_position() -> None:
    rows = [_sep(i, f"Calle {i}") for i in range(10)]
    for row in rows[:7]:
        row["geometry"] = set_srid(Point(100, 200), 6372)
    rows.append(
        rows[0]
        | {
            "source": "imip",
            "paired": False,
            "candidate_id": "imip_2024/1",
            "geometry": Point(100, 200, 5),
        }
    )
    assert _screen(rows)["point_rejection"].eq("placeholder").all()


def test_duplicate_shift_cannot_add_an_incompatible_building() -> None:
    rows = [_sep(i, f"Calle {i % 4}") for i in range(10)]
    rows.append(rows[0] | {"turno": "02", "domicilio": "Calle Quinta"})
    assert _screen(rows).geometry.notna().all()
