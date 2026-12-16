import sqlite3

import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import box

from tests.education_sql import report_sql, stage_education
from tests.formato_911_helpers import report
from tests.sql_helpers import sqlite_database

Report = dict[str, str | int | None]

POINTS = gpd.GeoSeries(
    gpd.points_from_xy([-106.485, -106.49, -106.490001], [31.7465] * 3), crs=4326
).to_crs(6372)
INSIDE, EDGE, OUTSIDE = POINTS.to_wkb()
MUNICIPALITY = box(POINTS[1].x, POINTS[0].y - 500, POINTS[0].x + 500, POINTS[0].y + 500)


def _report(cct: str, **fields: str | int | None) -> Report:
    return (
        report(entidad="08", municipio="037", n_municipi="JUÁREZ", clavecct=cct)
        | fields
    )


def _entry(cct: str, **changes: str | int | bytes | None) -> dict[str, object]:
    return {
        "catalogue_year": 2024,
        "cv_cct": cct,
        "longitud": "-106.485",
        "latitud": "31.7465",
        "geometry": INSIDE,
    } | changes


def _assess(
    reports: list[Report], entries: list[dict[str, object]], **thresholds: int
) -> list[sqlite3.Row]:
    boundary = gpd.GeoDataFrame(
        {"cvegeo": ["08037", "08028"]},
        geometry=[MUNICIPALITY, POINTS[2].buffer(50)],
        crs=6372,
    )
    with sqlite_database() as db:
        stage_education(
            db,
            pd.DataFrame(reports, dtype=object),
            pd.DataFrame(entries),
            boundary.to_wkb(),
        )
        db.row_factory = sqlite3.Row
        return db.execute(report_sql(**thresholds)).fetchall()


def test_boundary_and_national_outcomes() -> None:
    assert POINTS.covered_by(MUNICIPALITY).tolist() == [True, True, False]
    reports = [
        _report("EDGE", localidad="0643"),
        _report("OUTSIDE"),
        _report("MISSING"),
        _report("INVALID"),
        _report("OUTSIDE", periodo="I2526", municipio="028"),
        _report("NAMESAKE", entidad="99"),
        _report("LATER", periodo="I2627"),
    ]
    entries = [
        _entry("EDGE", geometry=EDGE, longitud="-106.49"),
        _entry("OUTSIDE", geometry=OUTSIDE, longitud="-106.490001"),
        _entry("MISSING", catalogue_year=2025),
        _entry("INVALID", geometry=None, longitud="ND"),
        _entry("OUTSIDE", catalogue_year=2025),
        _entry("NAMESAKE"),
    ]
    rows = _assess(reports, entries)
    assert len(rows) == len(reports)
    assert {(r["clavecct"], r["periodo"]): tuple(r[-5:]) for r in rows} == {
        ("EDGE", "I2425"): (EDGE, "retained", "sep_2024", "credible_original", 0),
        ("OUTSIDE", "I2425"): (None, "unresolved", None, "outside_municipality", None),
        ("MISSING", "I2425"): (None, "unresolved", None, "missing_entry", None),
        ("INVALID", "I2425"): (None, "unresolved", None, "unusable_point", None),
        ("OUTSIDE", "I2526"): (
            INSIDE,
            "unassessed",
            "sep_2025",
            "outside_assessment_scope",
            0,
        ),
        ("NAMESAKE", "I2425"): (
            INSIDE,
            "unassessed",
            "sep_2024",
            "outside_assessment_scope",
            0,
        ),
        ("LATER", "I2627"): (None, "unassessed", None, "missing_entry", None),
    }


@pytest.mark.parametrize(
    ("count", "streets", "thresholds", "reason"),
    [
        (9, 5, {}, "credible_original"),
        (10, 4, {}, "shared_point"),
        (10, 5, {}, "incompatible_addresses"),
        (9, 5, {"sep_cluster_min_ccts": 9}, "incompatible_addresses"),
        (10, 4, {"sep_cluster_min_addresses": 4}, "incompatible_addresses"),
        (10, 5, {"sep_cluster_min_ccts": 11}, "credible_original"),
        (10, 5, {"sep_cluster_min_addresses": 6}, "shared_point"),
    ],
)
def test_cluster_thresholds(
    count: int, streets: int, thresholds: dict[str, int], reason: str
) -> None:
    distinct = [
        "Av. México Norte #2",
        "AVENIDA MEXICO SUR 2",
        "Calle 5",
        "Calle 6",
        "AVENIDA MEXICO NORTE 3",
    ]
    addresses = [
        *distinct[:streets],
        " AVDA  MÉXICO  NTE. NUM. 2",
        "S/N",
        None,
        "DOMICILIO CONOCIDO",
        "CALLE SIN NOMBRE",
        "Av México Norte sin número",
    ]
    reports = [_report(str(i), domicilio=addresses[i]) for i in range(count)]
    reports.append(reports[0] | {"turno": "2", "n_turno": "VESPERTINO"})
    entries = [
        _entry(str(i), longitud="-106.485" + "0" * i, latitud="31.7465" + "0" * i)
        for i in range(count)
    ]
    rows = _assess(reports, entries, **thresholds)
    assert len(rows) == count + 1
    assert {r["location_reason"] for r in rows} == {reason}
    if reason == "incompatible_addresses":
        assert all(r[-5:] == (None, "unresolved", None, reason, None) for r in rows)
    else:
        assert all(r[-5:] == (INSIDE, "retained", "sep_2024", reason, 0) for r in rows)


def test_shared_campus_does_not_supply_conflicting_streets() -> None:
    variants = [
        "Blvd. Juárez 10",
        "BOULEVARD JUAREZ NO. 10",
        "Bulevar Juárez #10",
        "BVD JUAREZ EXT 10 INT 2",
        "Bvd. Juárez Exterior 10 Interior 3",
        "Bvd Juárez S/N",
        "Bvd Juárez sin número",
        "S/N",
        None,
        "",
    ]
    reports = [_report(str(i), domicilio=address) for i, address in enumerate(variants)]
    rows = _assess(
        reports, [_entry(str(i)) for i in range(10)], sep_cluster_min_addresses=2
    )
    assert len(rows) == 10
    assert all(r["location_reason"] == "shared_point" for r in rows)
    assert all(r["geometry"] == INSIDE for r in rows)


@pytest.mark.parametrize(
    ("pine", "other", "expected"),
    [
        (
            ["Calle Pino", "Pino"],
            ["Calle Abeto", "Calle Sauce", "Calle Roble"],
            "shared_point",
        ),
        (
            ["Calle Pino", "Pino 12", "Pino S/N"],
            ["Abeto", "Sauce", "Roble"],
            "shared_point",
        ),
        (
            ["Calle Pino 12", "Pino 12", "Calle Pino"],
            ["Abeto", "Sauce", "Roble"],
            "shared_point",
        ),
        (
            ["Calle Pino 12", "Pino 13"],
            ["Abeto", "Sauce", "Roble"],
            "incompatible_addresses",
        ),
        (
            ["Calle Pino", "Av. Pino", "Pino"],
            ["Abeto", "Sauce", "Roble"],
            "incompatible_addresses",
        ),
        (
            ["Calle Pino 12", "Av. Pino 12", "Pino 12"],
            ["Abeto", "Sauce", "Roble"],
            "incompatible_addresses",
        ),
        (["Calle Pino 12", "Av. Pino", "Pino 13"], ["Abeto", "Sauce"], "shared_point"),
        (
            ["Calle Pino 12", "Av. Pino", "Pino 13"],
            ["Abeto", "Sauce", "Roble"],
            "incompatible_addresses",
        ),
        (
            ["Pino Norte", "Calle Pino Sur"],
            ["Calle 5", "Calle 6", "Av. 5"],
            "incompatible_addresses",
        ),
    ],
)
def test_cluster_counts_only_incompatible_street_details(
    pine: list[str], other: list[str], expected: str
) -> None:
    addresses = [*pine, *other]
    reports = [
        _report(str(i), domicilio=addresses[i % len(addresses)]) for i in range(10)
    ]
    rows = _assess(reports, [_entry(str(i)) for i in range(10)])
    assert len(rows) == 10
    assert {row["location_reason"] for row in rows} == {expected}


@pytest.mark.parametrize(
    ("axis", "nearby"),
    [("longitud", "-106.485000000000000001"), ("latitud", "31.746500000000000001")],
)
def test_cluster_membership_uses_only_same_cycle_exact_inventory_positions(
    axis: str, nearby: str
) -> None:
    reports = [_report(str(i), domicilio=f"Calle {i}") for i in range(10)]
    entries = [_entry(str(i)) for i in range(10)]
    entries[-1][axis] = nearby
    reports.extend(
        [
            _report("OTHER", municipio="028"),
            _report("EXCLUDED", nivel="INICIAL"),
            _report("NEXT", periodo="I2526"),
        ]
    )
    entries.extend(
        [
            _entry("OTHER"),
            _entry("EXCLUDED"),
            _entry("NEXT", catalogue_year=2025),
            _entry("UNREPORTED"),
        ]
    )
    rows = _assess(reports, entries)
    assert len(rows) == 12
    assert all(r["geometry"] == INSIDE for r in rows)
    assert all(
        r["location_reason"] == "credible_original"
        for r in rows
        if r["municipio"] == "037"
    )
