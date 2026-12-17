from pathlib import Path
from unittest.mock import Mock, patch

import geopandas as gpd
import pandas as pd
import pytest
from shapely import Point, box
from sqlalchemy.engine import Connection

from census_processing.defs.assets.education.reconciliation.addresses import (
    screen_points,
)
from census_processing.defs.assets.education.reconciliation.assets import load_distances
from census_processing.defs.assets.education.reconciliation.denue import (
    denue_candidates,
)
from census_processing.defs.assets.education.reconciliation.denue_sites import (
    resolve_sites,
)
from census_processing.defs.assets.education.reconciliation.evidence import (
    site_evidence,
)
from census_processing.defs.assets.education.reconciliation.identity import counterparts
from census_processing.defs.assets.education.reconciliation.selection import (
    select_locations,
)
from census_processing.readers.formato_911 import KEY
from census_processing.readers.location_corrections import (
    FIELDS,
    read_location_corrections,
)
from tests.test_reconciliation_denue import directory
from tests.test_reconciliation_denue_sites import _evaluate, _pairs
from tests.test_reconciliation_evidence import COVER
from tests.test_reconciliation_evidence import SERVICE as SCHOOL

CCT = "08DPR0001A"
NAME = "José Martí 2"
ADDRESS = "Av. Constitución Nte. 12B Int. 2"
SERVICE = {
    "periodo": "I2425",
    "clavecct": CCT,
    "nivel": "PRIMARIA",
    "turno": "1",
    "cve_loc": "080370001",
    "n_cct": NAME,
    "n_turno": "MATUTINO",
    "domicilio": ADDRESS,
}
REPORTS = pd.DataFrame(
    [
        SERVICE,
        SERVICE | {"turno": "2", "n_turno": "VESPERTINO"},
        SERVICE | {"periodo": "I2526"},
    ]
)
CATALOGUE = gpd.GeoDataFrame(
    {
        "cv_cct": [CCT],
        "catalogue_year": 2024,
        "c_nombre": NAME,
        "tiponivelsub_c_servicion2": "PRIMARIA",
    },
    geometry=[Point(0, 0)],
    crs=6372,
)
IMIP = gpd.GeoDataFrame(
    {
        "clave": [CCT],
        "edition": "2025-2026",
        "layer": "Primarias_2025-2026",
        "source_record": 71,
        "nivel": "PRIMARIA",
        "turno": "MATUTINO",
        "nombre": NAME,
        "direccion": "Calle Oriente 7",
    },
    geometry=[Point(3, 4)],
    crs=6372,
)


@pytest.fixture
def empty(tmp_path: Path) -> gpd.GeoDataFrame:
    path = tmp_path / "corrections.csv"
    path.write_text(",".join(FIELDS))
    return read_location_corrections(path)


@pytest.fixture
def review() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        REPORTS.iloc[:1][KEY].assign(
            expected_name="JOSE MARTI 2",
            expected_address="Avenida Constitución Norte 12B Interior 2",
            evidence_source="survey",
            justification="Visit",
            inside_municipality=True,
            boundary_explanation=None,
        ),
        geometry=[Point(300, 400)],
        crs=6372,
    )


def test_exact_review_keeps_dispute_and_inventory(review: gpd.GeoDataFrame) -> None:
    candidates = screen_points(counterparts(REPORTS, CATALOGUE, IMIP.iloc[:0]))
    before = REPORTS.copy()
    decisions, rows = select_locations(REPORTS, candidates, review)
    pd.testing.assert_frame_equal(REPORTS, before)
    pd.testing.assert_frame_equal(decisions[KEY], REPORTS[KEY])
    assert decisions["location_status"].tolist() == [
        "corrected",
        "retained",
        "corrected",
    ]
    assert decisions["location_source"].tolist() == [
        "manual_survey",
        "sep_2024",
        "sep_2024",
    ]
    assert decisions["location_reason"].iloc[0] == "manual_exception"
    assert decisions.geometry.iloc[0] == review.geometry.item()
    assert decisions["location_displacement_m"].iloc[:2].tolist() == [500, 0]
    assert pd.isna(decisions["location_displacement_m"].iloc[2])
    disputed = rows.loc[rows["dispute"]]
    assert set(disputed["source"]) == {"manual", "sep"}
    assert disputed["cve_loc"].eq("080370001").all()
    assert disputed["selected"].sum() == 1
    assert disputed["confidence"].eq("low").all()


def test_review_without_other_evidence(review: gpd.GeoDataFrame) -> None:
    reports = REPORTS.iloc[:1]
    rows = screen_points(counterparts(reports, CATALOGUE.iloc[:0], IMIP.iloc[:0]))
    outside = review.assign(
        inside_municipality=False, boundary_explanation="Campus validated"
    )
    decisions, evidence = select_locations(reports, rows, outside)
    assert decisions["location_source"].item() == "manual_survey"
    assert decisions["location_displacement_m"].isna().all()
    assert evidence["confidence"].item() == "high"
    assert evidence["outcome"].item() == "located"


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("turno", "3", "missing Juárez"),
        ("periodo", "I2324", "missing Juárez"),
        ("nivel", "PREESCOLAR", "missing Juárez"),
        ("clavecct", "B", "missing Juárez"),
        ("turno", None, "key"),
        ("expected_name", "José Martí 3", "name"),
        ("expected_name", None, "name"),
        ("expected_address", None, "address"),
        ("expected_address", "Avenida Constitución Norte 12B", "address"),
        ("expected_address", "Avenida Constitución Norte 12A Int 2", "address"),
        ("expected_address", "Calle Constitución Norte 12B Int 2", "address"),
        ("expected_address", "Avenida Constitución Sur 12B Int 2", "address"),
        ("evidence_source", " ", "evidence"),
        ("justification", None, "justification"),
        ("inside_municipality", None, "boundary"),
        ("inside_municipality", False, "boundary"),
        ("geometry", None, "point"),
        ("geometry", Point(), "point"),
        ("geometry", box(0, 0, 1, 1), "point"),
    ],
)
def test_invalid_review(
    review: gpd.GeoDataFrame, field: str, value: object, message: str
) -> None:
    rows = screen_points(counterparts(REPORTS, CATALOGUE, IMIP))
    review[field] = pd.Series([value])
    with pytest.raises(ValueError, match=message):
        select_locations(REPORTS, rows, review)


def test_reject_duplicate_or_unvalidated_correction(review: gpd.GeoDataFrame) -> None:
    rows = screen_points(counterparts(REPORTS, CATALOGUE, IMIP))
    with pytest.raises(ValueError, match="Duplicate"):
        select_locations(REPORTS, rows, pd.concat([review, review]))
    with pytest.raises(ValueError, match="inside_municipality"):
        select_locations(REPORTS, rows, review.drop(columns="inside_municipality"))
    with pytest.raises(ValueError, match="validated"):
        select_locations(REPORTS, rows.assign(source="manual"), review)


@pytest.mark.parametrize("year", [2024, 2025])
def test_alternate_requires_continuity_and_applicable_dates(
    year: int, empty: gpd.GeoDataFrame
) -> None:
    reports = REPORTS.iloc[[0, 2]].assign(domicilio=None)
    rows = screen_points(
        counterparts(reports, CATALOGUE.assign(catalogue_year=year), IMIP.iloc[:0])
    )
    decisions, _ = select_locations(reports, rows, empty)
    assert decisions["location_source"].eq(f"sep_{year}").all()
    paired = rows["paired"]
    assert decisions.loc[paired, "location_status"].item() == "retained"
    assert decisions.loc[~paired, "location_status"].item() == "corrected"
    for mask, expected in [(paired, "retained"), (~paired, "unresolved")]:
        single, _ = select_locations(reports[mask.to_numpy()], rows[mask], empty)
        assert single["location_status"].item() == expected
    rows["site_valid_from" if year == 2025 else "site_valid_until"] = rows.loc[
        paired, "periodo"
    ].item()
    decisions, evidence = select_locations(reports, rows, empty)
    assert decisions.loc[~paired, "location_status"].item() == "unresolved"
    assert evidence["credible"].all()
    assert evidence["date_compatible"].eq(paired).all()


def test_only_imip_after_placeholder(empty: gpd.GeoDataFrame) -> None:
    reports = pd.DataFrame(
        [SERVICE, SERVICE | {"clavecct": "B", "domicilio": "Calle Sur"}]
    )
    catalogue = pd.concat([CATALOGUE, CATALOGUE.assign(cv_cct="B")])
    candidates = screen_points(
        counterparts(reports, catalogue, IMIP), min_ccts=2, min_addresses=2
    )
    decisions, rows = select_locations(reports, candidates, empty)
    assert decisions.iloc[0, 4:].tolist() == [
        Point(3, 4),
        "corrected",
        "imip_2025-2026/Primarias_2025-2026/71",
        "school_identity",
        5,
    ]
    assert rows.loc[rows["selected"], "confidence"].item() == "low"
    assert rows.loc[rows["paired"], "point_rejection"].eq("placeholder").all()
    assert rows.loc[rows["paired"], "geometry"].isna().all()
    assert decisions["location_status"].iloc[1] == "unresolved"


@pytest.mark.parametrize(
    ("shift", "campus", "selected"),
    [
        ("UNITARIA", False, True),
        ("", False, True),
        ("VESPERTINO", False, False),
        ("VESPERTINO", True, True),
    ],
)
def test_shift_support(
    empty: gpd.GeoDataFrame, shift: str, *, campus: bool, selected: bool
) -> None:
    reports = REPORTS.iloc[:1]
    rows = screen_points(
        counterparts(
            reports, CATALOGUE.iloc[:0], IMIP.assign(turno=shift, direccion=ADDRESS)
        )
    )
    decisions, evidence = select_locations(
        reports, rows.assign(campus_support=campus), empty
    )
    assert evidence["selected"].item() == selected
    assert decisions["turno"].item() == "1"
    assert evidence["source_shift"].item() == shift


def test_mistaken_identity_and_move(empty: gpd.GeoDataFrame) -> None:
    reports = REPORTS.iloc[[0, 2]]
    rows = screen_points(counterparts(reports, CATALOGUE.iloc[:0], IMIP))
    decisions, evidence = select_locations(
        reports, rows.assign(site_valid_until="I2425"), empty
    )
    assert evidence["outcome"].tolist() == ["located", "candidate_identified"]
    assert decisions.geometry.isna().tolist() == [False, True]
    decisions, evidence = select_locations(
        reports, rows.assign(incompatible_premises=True), empty
    )
    assert decisions.geometry.isna().all()
    assert evidence["outcome"].eq("candidate_identified").all()
    for invalid in [
        rows.assign(mistaken_identity=True),
        screen_points(
            counterparts(
                reports, CATALOGUE.iloc[:0], IMIP.assign(nombre="José Martí 3")
            )
        ),
    ]:
        decisions, evidence = select_locations(reports, invalid, empty)
        assert decisions.geometry.isna().all()
        assert evidence["outcome"].eq("unmatched").all()


def test_unusable_and_missing_are_distinct(empty: gpd.GeoDataFrame) -> None:
    reports = pd.DataFrame([SERVICE, SERVICE | {"clavecct": "B"}])
    rows = screen_points(
        counterparts(
            reports,
            CATALOGUE.set_geometry(gpd.GeoSeries([None], crs=6372)),
            IMIP.iloc[:0],
        )
    )
    decisions, evidence = select_locations(reports, rows, empty)
    assert decisions["location_status"].eq("unresolved").all()
    assert decisions["location_reason"].tolist() == [
        "unusable_point",
        "missing_identity",
    ]
    assert (
        decisions[["geometry", "location_source", "location_displacement_m"]]
        .isna()
        .all()
        .all()
    )
    assert evidence["outcome"].tolist() == ["candidate_identified", "unmatched"]
    assert evidence["cve_loc"].eq("080370001").all()
    assert evidence["candidate_id"].tolist() == [f"sep/2024/{CCT}", "unmatched"]
    assert evidence["confidence"].tolist() == ["low", "none"]
    assert not evidence["selected"].any()


def test_empty_observations_with_nullable_fields(empty: gpd.GeoDataFrame) -> None:
    rows = screen_points(counterparts(REPORTS, CATALOGUE.iloc[:0], IMIP.iloc[:0]))
    decisions, evidence = select_locations(
        REPORTS, rows.astype({"source": "string"}), empty
    )
    assert decisions.crs == 6372
    assert decisions.geometry.isna().all()
    assert evidence["source"].isna().all()
    assert evidence["selected"].tolist() == [False] * len(REPORTS)


@pytest.mark.parametrize(
    ("distance", "address", "campus", "located"),
    [
        (50, False, False, True),
        (50.01, False, False, False),
        (100, True, False, True),
        (100.01, True, False, False),
        (300, True, True, True),
        (300.01, True, True, False),
    ],
)
def test_pairwise_bands(
    empty: gpd.GeoDataFrame,
    distance: float,
    *,
    address: bool,
    campus: bool,
    located: bool,
) -> None:
    reports = REPORTS.iloc[:1]
    catalogue = CATALOGUE.assign(
        inmueble_c_vialidad_principal="Av. Constitución Norte" if address else None
    )
    municipal = IMIP.assign(
        direccion=ADDRESS if address else None,
        geometry=gpd.GeoSeries([Point(distance, 0)], crs=6372),
    )
    candidates = screen_points(counterparts(reports, catalogue, municipal))
    decisions, rows = select_locations(
        reports, candidates.assign(campus_support=campus), empty
    )
    assert rows["credible"].all()
    assert rows["selected"].sum() == int(located)
    if located:
        assert decisions["location_status"].item() == "retained"
        assert decisions["location_displacement_m"].item() == 0
        assert rows["report_confidence"].eq("high").all()
        assert rows["winner_distance_m"].tolist() == [0, distance]
    else:
        assert rows["dispute"].all()
        assert rows["outcome"].eq("candidate_identified").all()
        assert rows["report_confidence"].eq("low").all()
        assert decisions["location_reason"].item() == "competing_premises"
        assert (
            decisions[["geometry", "location_source", "location_displacement_m"]]
            .isna()
            .all()
            .all()
        )


def test_no_chaining_or_previous_winner(empty: gpd.GeoDataFrame) -> None:
    reports = REPORTS.iloc[:1]
    municipal = pd.concat(
        [
            IMIP.assign(
                geometry=gpd.GeoSeries([Point(x, 0)], crs=6372),
                source_record=i,
                direccion=ADDRESS,
            )
            for i, x in enumerate((-60, 60))
        ]
    )
    points = screen_points(counterparts(reports, CATALOGUE, municipal))
    decisions, rows = select_locations(reports, points, empty)
    assert rows["dispute"].all()
    assert not rows["selected"].any()
    stale = points.iloc[::-1].assign(
        selected=True,
        location_reason="school_identity",
        outcome="located",
        confidence="high",
        dispute=False,
    )
    repeated, _ = select_locations(reports, stale, empty)
    pd.testing.assert_frame_equal(decisions, repeated)


@pytest.mark.parametrize(
    "street", ["Calle Constitución Nte. 12", "Av. Constitución Nte. 15"]
)
def test_conflicting_buildings_and_campus(empty: gpd.GeoDataFrame, street: str) -> None:
    reports = REPORTS.iloc[:1]
    catalogue = CATALOGUE.assign(
        inmueble_c_vialidad_principal="Av. Constitución Norte", inmueble_n_extnum="12"
    )
    points = screen_points(
        counterparts(reports, catalogue, IMIP.assign(direccion=street))
    )
    decisions, rows = select_locations(
        reports,
        points.assign(
            campus_support=True, campus_blocks=pd.Series([("first",), ("second",)])
        ),
        empty,
    )
    assert rows["dispute"].all()
    assert decisions.geometry.isna().all()
    decisions, rows = select_locations(
        reports, points.assign(campus_support=[False, True]), empty
    )
    assert decisions["location_reason"].item() == "corroborated_position"
    assert decisions["location_displacement_m"].item() == 5
    assert rows.loc[rows["selected"], "source"].item() == "imip"
    assert False in rows.iloc[-1]["address_readings"][0].report.values()


def test_shift_edition_and_observation_order(empty: gpd.GeoDataFrame) -> None:
    reports = REPORTS.iloc[:1]
    municipal = pd.concat(
        [
            IMIP.assign(
                edition="2024-2025",
                source_record=i,
                turno=shift,
                geometry=gpd.GeoSeries([Point(i, 0)], crs=6372),
            )
            for i, shift in [(1, "VESPERTINO"), (3, "MATUTINO"), (2, "MATUTINO")]
        ]
        + [IMIP]
    )
    points = screen_points(counterparts(reports, CATALOGUE.iloc[:0], municipal)).assign(
        campus_support=True
    )
    for ordered in [points, points.iloc[::-1]]:
        decisions, rows = select_locations(reports, ordered, empty)
        assert rows["eligible"].all()
        assert decisions.geometry.item() == Point(2, 0)
        assert decisions["location_reason"].item() == "campus_agreement"
        assert not rows["dispute"].any()


def test_alternate_before_imip_without_multiplying_sep_support(
    empty: gpd.GeoDataFrame,
) -> None:
    reports = REPORTS.iloc[[0, 2]]
    points = screen_points(counterparts(reports, CATALOGUE, IMIP))
    decisions, rows = select_locations(reports, points, empty)
    assert decisions["location_status"].tolist() == ["retained", "corrected"]
    assert decisions["location_source"].eq("sep_2024").all()
    assert rows.groupby(KEY)["selected"].sum().eq(1).all()
    sep = pd.concat([CATALOGUE, CATALOGUE.assign(catalogue_year=2025)])
    repeated = screen_points(counterparts(reports, sep, IMIP.iloc[:0]))
    decisions, rows = select_locations(reports, repeated, empty)
    assert decisions["location_status"].eq("retained").all()
    assert rows["report_confidence"].eq("low").all()


def test_report_address_alone_does_not_link_another_street(
    empty: gpd.GeoDataFrame,
) -> None:
    reports = REPORTS.iloc[:1]
    catalogue = CATALOGUE.assign(
        inmueble_c_vialidad_principal="Avenida Constitución Norte"
    )
    municipal = IMIP.assign(geometry=gpd.GeoSeries([Point(60, 0)], crs=6372))
    points = screen_points(counterparts(reports, catalogue, municipal))
    decisions, rows = select_locations(reports, points, empty)
    assert rows["address_support"].tolist() == [True, False]
    assert decisions["location_reason"].item() == "competing_premises"


@pytest.mark.parametrize(
    "restriction",
    [
        {"site_valid_from": "I2526"},
        {"site_valid_until": "I2324"},
        {"date_compatible": False},
        {"relocation_conflict": True},
        {"incompatible_premises": True},
        {"mistaken_identity": True},
    ],
)
def test_inapplicable_site_cannot_corroborate_directory(
    empty: gpd.GeoDataFrame, restriction: dict
) -> None:
    point = Point(2, 3)
    entry = {"geometry": point, "edition": "2024_11"}
    points = _evaluate(entry, imip=({"geometry": point} | restriction,))
    decisions, rows = select_locations(points.iloc[:1], points, empty)
    assert decisions["location_status"].item() == "unresolved"
    municipal, listing = rows.iloc[1], rows.iloc[2]
    assert listing["imip_distance_m"] == 0
    assert listing["distances_m"][municipal["candidate_id"]] == 0
    assert listing["denue_evidence"] == ()
    assert not listing["denue_correspondence"]
    assert not listing["denue_fallback"]
    assert not municipal["denue_support"]

    points = _evaluate(entry | restriction, imip=({"geometry": point},))
    decisions, rows = select_locations(points.iloc[:1], points, empty)
    assert decisions["location_reason"].item() == "school_identity"
    assert not rows.iloc[-1]["denue_fallback"]
    assert rows.iloc[1]["denue_sources"] == ()


def test_directory_eligibility_and_provenance(empty: gpd.GeoDataFrame) -> None:
    entry = {"geometry": Point(4, 3), "nom_vial": "Luna", "id": 42}
    points = _evaluate(entry, entry | {"edition": "2024_11"}, street="Luna")
    reports = points.iloc[:1]
    decisions, rows = select_locations(reports, points, empty)
    assert decisions.geometry.item() == entry["geometry"]
    assert decisions["location_source"].item() == "denue_2024_11/42"
    assert decisions["location_reason"].item() == "denue_fallback"
    assert rows["report_confidence"].eq("moderate").all()
    assert rows["selected"].sum() == 1

    only = points.loc[points["source"].eq("denue")]
    for field in (
        "date_compatible",
        "denue_correspondence",
        "denue_fallback",
        "level_match",
    ):
        decisions, rows = select_locations(
            reports, only.assign(**{field: False}), empty
        )
        assert decisions.geometry.isna().all()
        assert rows["credible"].all() == (
            field in {"date_compatible", "denue_fallback"}
        )
        assert rows["report_confidence"].eq("none").all() == (
            not rows["credible"].any()
        )

    supported = _evaluate(
        entry, street="Luna", imip=({"geometry": Point(0, 0), "direccion": "Luna"},)
    )
    decisions, rows = select_locations(reports, supported, empty)
    assert decisions["location_source"].item() == "imip_2024-2025/PRIMARIA/0"
    assert decisions["location_reason"].item() == "denue_agreement"
    assert rows["report_confidence"].eq("high").all()


def test_competing_directory_sites_with_no_other_point(empty: gpd.GeoDataFrame) -> None:
    first = {"geometry": Point(0, 0), "nom_vial": "Sol", "numero_ext": "1"}
    second = {"geometry": Point(4, 3), "nom_vial": "Sol", "numero_ext": "2"}
    points = _evaluate(first, second, street="Sol")
    decisions, rows = select_locations(points.iloc[:1], points, empty)
    assert rows["dispute"].all()
    assert rows["report_confidence"].eq("low").all()
    assert decisions["location_reason"].item() == "competing_premises"
    points = _evaluate(first, second, street="Sol 2")
    decisions, _ = select_locations(points.iloc[:1], points, empty)
    assert decisions.geometry.item() == second["geometry"]


@pytest.mark.parametrize("competing", [False, True])
def test_montesquieu_primary_and_preschool(
    empty: gpd.GeoDataFrame, *, competing: bool
) -> None:
    school = "Colegio Montesquieu"
    street = "Paseo Tres Cantos"
    primary, pre = "08PPR0027A", "08PJN0690G"
    reports = pd.DataFrame(
        [
            SERVICE | {"clavecct": primary},
            SERVICE | {"clavecct": pre, "nivel": "PREESCOLAR"},
        ]
    ).assign(n_cct=school, domicilio=street)
    catalogue = CATALOGUE.assign(
        cv_cct=primary,
        c_nombre=school,
        inmueble_c_vialidad_principal=street,
        geometry=gpd.GeoSeries([Point(2, 3)], crs=6372),
    )
    muni = pd.concat(
        [
            IMIP.assign(
                clave=cct,
                nombre=school,
                direccion=street + " 911",
                nivel=level,
                layer=level,
                geometry=gpd.GeoSeries([Point(x, 3)], crs=6372),
            )
            for cct, level, x in (
                (primary, "PRIMARIA", 3665.65),
                (pre, "PREESCOLAR", 3669.65),
            )
        ]
    )
    entry: dict[str, object] = {
        "id": 8594944,
        "nom_estab": school,
        "nom_vial": street,
        "codigo_act": 611121,
        "geometry": Point(3631.65, 3),
    }
    listings = directory(entry, entry | {"edition": "2024_11"})
    candidates = pd.concat(
        [counterparts(reports, catalogue, muni), denue_candidates(reports, listings)],
        ignore_index=True,
    )
    history = pd.DataFrame([SCHOOL | {"nomserv": school}] if competing else [])
    rows = site_evidence(
        screen_points(candidates), pd.DataFrame([COVER]), pd.DataFrame(), history
    )
    with patch.object(pd, "read_sql", side_effect=_pairs):
        points = resolve_sites(load_distances(Mock(spec=Connection), rows))
    decisions, evidence = select_locations(reports, points, empty)
    result = decisions.iloc[0]
    assert decisions.geometry.iloc[1] == Point(3669.65, 3)
    assert decisions["location_reason"].iloc[1] == "address_agreement"
    directory_rows = evidence.loc[evidence["source"].eq("denue")]
    assert directory_rows["clavecct"].tolist() == [primary, primary]
    assert directory_rows["imip_distance_m"].eq(34).all()
    primary_rows = evidence.loc[evidence["clavecct"].eq(primary)]
    assert primary_rows["credible"].all()
    if competing:
        assert result["location_reason"] == "competing_premises"
        assert primary_rows["outcome"].eq("candidate_identified").all()
        assert not primary_rows["selected"].any()
        assert primary_rows["report_confidence"].eq("low").all()
    else:
        assert result["geometry"] == Point(3665.65, 3)
        assert result["location_source"] == "imip_2025-2026/PRIMARIA/71"
        assert result["location_reason"] == "corroborated_position"
        assert result["location_displacement_m"] == pytest.approx(3663.65)
        assert primary_rows["report_confidence"].eq("high").all()
        assert directory_rows["winner_distance_m"].eq(34).all()
