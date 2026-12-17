"""Exercise the production joins and site evaluation with synthetic spatial facts."""

import json
from itertools import combinations
from math import hypot
from unittest.mock import Mock, patch

import geopandas as gpd
import pandas as pd
import pytest
from shapely import Point
from sqlalchemy.engine import Connection

from census_processing.defs.assets.education.reconciliation.addresses import (
    screen_points,
)
from census_processing.defs.assets.education.reconciliation.assets import (
    load_directory,
    load_distances,
)
from census_processing.defs.assets.education.reconciliation.denue import (
    DENUE_SQL,
    denue_candidates,
)
from census_processing.defs.assets.education.reconciliation.denue_sites import (
    resolve_sites,
)
from census_processing.defs.assets.education.reconciliation.evidence import (
    site_evidence,
)
from census_processing.defs.assets.education.reconciliation.identity import counterparts
from tests.formato_911_helpers import report
from tests.test_reconciliation_denue import directory
from tests.test_reconciliation_evidence import BLOCK, COVER, FACE, OTHER, SERVICE

SCHOOL = "República de Argentina"
CCT = "08DPR2572R"
POINT = Point(2, 3)
ENTRY: dict[str, object] = {"geometry": POINT}


def _pairs(sql: str, connection: Connection, *, params: dict) -> pd.DataFrame:
    assert connection is not None
    assert "ST_Distance" in sql
    assert "6372" in sql
    assert "using (report_id)" in sql
    points = json.loads(params["points"])
    return pd.DataFrame(
        [
            (a["i"], b["i"], hypot(a["x"] - b["x"], a["y"] - b["y"]))
            for a, b in combinations(points, 2)
            if a["report_id"] == b["report_id"]
        ]
    )


def _evaluate(
    *entries: dict,
    street: str | None = None,
    identity: tuple[str, str, str] = (SCHOOL, "PRIMARIA", CCT),
    catalogue: dict | None = None,
    imip: tuple[dict, ...] = (),
    spatial: tuple[tuple[dict, ...], tuple[dict, ...], tuple[dict, ...]] = ((), (), ()),
) -> gpd.GeoDataFrame:
    school, level, cct = identity
    blocks, faces, schools = spatial
    reports = pd.DataFrame(
        [
            report(
                clavecct=cct,
                n_cct=school,
                cve_loc=BLOCK[:9],
                domicilio=street,
                nivel=level,
            )
        ]
    )
    sep = gpd.GeoDataFrame(
        [
            {
                "cv_cct": cct,
                "c_nombre": school,
                "catalogue_year": 2024,
                "tiponivelsub_c_servicion2": level,
                "geometry": None,
            }
            | (catalogue or {})
        ],
        geometry="geometry",
        crs=6372,
    )
    muni = gpd.GeoDataFrame(
        [
            {
                "clave": cct,
                "nombre": school,
                "nivel": level,
                "turno": "MATUTINO",
                "edition": "2024-2025",
                "layer": level,
                "source_record": i,
                "geometry": None,
                "direccion": None,
            }
            | item
            for i, item in enumerate(imip or ({},))
        ],
        geometry="geometry",
        crs=6372,
    )
    candidates = gpd.GeoDataFrame(
        pd.concat(
            [
                counterparts(reports, sep, muni),
                denue_candidates(reports, directory(*entries)),
            ],
            ignore_index=True,
        ),
        geometry="geometry",
    )
    rows = site_evidence(
        screen_points(candidates),
        pd.DataFrame(blocks),
        pd.DataFrame(faces),
        pd.DataFrame(schools),
    )
    with patch.object(pd, "read_sql", side_effect=_pairs) as read:
        result = resolve_sites(load_distances(Mock(spec=Connection), rows))
        read.assert_called_once()
    assert result.geometry.equals(rows.geometry)
    return result


def test_read_directory() -> None:
    connection = Mock(spec=Connection)
    raw = directory(ENTRY, ENTRY | {"edition": "2024_11"})
    with patch.object(gpd, "read_postgis", return_value=raw) as read:
        assert load_directory(connection).equals(raw)
    read.assert_called_once_with(
        DENUE_SQL, connection, geom_col="geometry", params=None
    )


@pytest.mark.parametrize(
    ("entry", "street", "expected"),
    [
        (ENTRY, None, ()),
        (ENTRY | {"nom_vial": "Luna"}, "Luna", ("street",)),
        (
            ENTRY | {"nom_vial": "Luna", "nom_v_e_2": "Sol"},
            "Sol y Luna",
            ("intersection",),
        ),
        (ENTRY | {"nomb_asent": "México"}, None, ("neighborhood",)),
    ],
)
def test_code_free_geography(entry: dict, street: str | None, expected: tuple) -> None:
    row = _evaluate(
        entry, street=street, catalogue={"inmueble_c_nom_asen": "Colonia Mexico"}
    ).iloc[-1]
    assert row["denue_evidence"] == expected
    assert row["denue_correspondence"] == bool(expected)
    assert row["denue_fallback"] == bool(set(expected) - {"neighborhood"})
    assert pd.isna(row["imip_distance_m"])


@pytest.mark.parametrize("distance", [100, 100.01, 707])
def test_distances_and_other_shift(distance: float) -> None:
    rows = _evaluate(
        ENTRY,
        imip=(
            {"geometry": Point(2 + distance, 3)},
            {"geometry": Point(2 + 39, 3), "turno": "VESPERTINO"},
        ),
    )
    row = rows.iloc[-1]
    assert row["imip_distance_m"] == pytest.approx(distance)
    assert row["distances_m"][rows.iloc[2]["candidate_id"]] == 39
    assert row["distances_m"][rows.iloc[1]["candidate_id"]] == pytest.approx(distance)
    assert row["denue_correspondence"] == (distance <= 100)
    assert ("position" in row["denue_conflicts"]) == (distance > 300)
    assert rows.iloc[1]["denue_support"] == (distance <= 100)
    assert rows.iloc[0]["distances_m"] == {}


def test_independent_block_beyond_nearby_band() -> None:
    rows = _evaluate(
        ENTRY,
        catalogue={"geometry": Point(202, 3)},
        spatial=((COVER, COVER | {"x": 202}), (), ()),
    )
    assert rows.iloc[0]["denue_support"]
    assert rows.iloc[-1]["denue_evidence"] == ("block",)


def test_expired_addresses_and_blocks_cannot_identify_a_directory_site() -> None:
    rows = _evaluate(
        ENTRY | {"nom_vial": "Sol", "nom_v_e_1": "Luna", "nomb_asent": "Centro"},
        catalogue={
            "site_valid_until": "I2324",
            "geometry": Point(202, 3),
            "inmueble_c_nom_asen": "Centro",
            "inmueble_c_vialidad_principal": "Sol",
        },
        imip=({"site_valid_from": "I2526", "direccion": "Sol y Luna"},),
        spatial=((COVER, COVER | {"x": 202}), (FACE | {"nomvial": "Sol"},), ()),
    )
    listing = rows.iloc[-1]
    assert listing["block_key"] == rows.iloc[0]["block_key"] == BLOCK
    assert listing["direct_faces"]
    assert not listing["principal_face"]
    assert listing["denue_evidence"] == ()
    assert not listing["denue_fallback"]


def test_future_campus_cannot_create_a_competing_site() -> None:
    campus = SERVICE | {"nomserv": SCHOOL}
    rows = _evaluate(
        ENTRY | {"nom_vial": "Sol"},
        street="Sol",
        imip=({"site_valid_from": "I2526", "geometry": Point(602, 3)},),
        spatial=(
            (COVER, COVER | {"x": 602, "cvegeo": OTHER}),
            (),
            (campus, campus | {"cvegeo": OTHER}),
        ),
    )
    assert rows.iloc[1]["campus_matches"]
    assert not rows.iloc[1]["campus_qualified"]
    assert not rows["competing_campus"].any()
    assert rows.iloc[-1]["denue_fallback"]


@pytest.mark.parametrize("period", ["I2425", None])
def test_applicable_address_without_point_supports_fallback(period: str | None) -> None:
    rows = _evaluate(
        ENTRY | {"nom_vial": "Sol"},
        imip=(
            {"direccion": "Sol", "site_valid_from": period, "site_valid_until": period},
            {"direccion": "Luna", "site_valid_from": "I2526", "geometry": POINT},
        ),
    )
    listing = rows.iloc[-1]
    assert listing["denue_evidence"] == ("street",)
    assert listing["denue_fallback"]
    assert not rows.iloc[2]["denue_support"]


@pytest.mark.parametrize("relation", ["covered", "adjacent", "nearby", "face"])
def test_sewa_sewarame(relation: str) -> None:
    school = "Sewa Sewarame"
    entry = ENTRY | {
        "id": 536512,
        "nom_estab": school,
        "codigo_act": 611111,
        "nom_vial": "NINGUNO",
        "tipo_vial": "CALLE",
    }
    block = COVER | {
        "relation": relation,
        "distance_m": 4.4 if relation == "nearby" else 0,
        "face_ids": [1],
    }
    blocks = (block, COVER | {"cvegeo": OTHER}) if relation == "adjacent" else (block,)
    row = _evaluate(
        entry,
        street="Retorno de Creel",
        identity=(school, "PREESCOLAR", "08DCC0226P"),
        spatial=(blocks, (FACE | {"tipovial": "RETORNO", "nomvial": "DE CREEL"},), ()),
    ).iloc[-1]
    assert row["denue_correspondence"]
    assert row["denue_fallback"]
    assert row["candidate_address"].street is None
    assert "street" not in row["denue_evidence"]
    assert "road_type" in row["denue_conflicts"]
    assert row["shift_comparison"] == "absent"
    assert row["principal_face"] == (relation == "covered")
    assert row["surrounding_face"] == (relation != "covered")
    if relation == "nearby":
        assert row["block_relations"][0]["distance_m"] == 4.4
        assert row["cover_count"] == 0
        assert pd.isna(row["block_key"])


@pytest.mark.parametrize("neighborhood", [None, "Centro"])
def test_historical_namesake_requires_link_to_report(neighborhood: str | None) -> None:
    name = "Escuela primaria Benito Juárez"
    entry = ENTRY | {
        "id": 536657,
        "nom_estab": name,
        "nom_vial": "Otilio Montaño",
        "nomb_asent": neighborhood,
    }
    other = {"id": 7794688, "nom_estab": name, "geometry": Point(602, 3)}
    rows = _evaluate(
        entry,
        other,
        street="Calle Plutarco Elías S",
        identity=("Benito Juárez", "PRIMARIA", "08DPB0657J"),
        catalogue={"inmueble_c_nom_asen": "Centro"},
        spatial=((COVER,), (), (SERVICE | {"nomserv": name},)),
    ).iloc[2:]
    assert rows["source_id"].tolist() == ["536657", "7794688"]
    assert rows.iloc[0]["campus_support"]
    assert rows.iloc[0]["denue_correspondence"] == bool(neighborhood)
    assert not rows["shared_premises"].any()
    assert not rows["denue_fallback"].any()


def test_named_road_type_conflict_is_not_missing() -> None:
    row = _evaluate(
        ENTRY | {"nom_vial": "De Creel", "tipo_vial": "Calle"},
        street="Retorno de Creel",
        spatial=(
            (COVER,),
            (FACE | {"tipovial": "Retorno", "nomvial": "De Creel"},),
            (),
        ),
    ).iloc[-1]
    assert row["principal_face"]
    assert "road_type" in row["denue_conflicts"]
    assert not row["denue_fallback"]


def test_campo_grande_two_editions() -> None:
    entry = ENTRY | {
        "id": 561486,
        "raz_social": CCT + " MATUTINO",
        "nom_vial": "Campo Grande",
        "nom_v_e_1": "Paseo del Sur",
        "nom_v_e_2": "Pergamino",
    }
    rows = _evaluate(
        entry,
        entry | {"edition": "2024_11"},
        street="Paseo del Sur 3322",
        imip=({"direccion": "3322 Campo Grande", "geometry": Point(30, 3)},),
    )
    links = rows.iloc[2:]
    assert links["denue_fallback"].all()
    assert links["repeated"].sum() == 1
    assert not links["denue_competition"].any()
    assert not links["principal_face"].any()
    assert all(a.exterior is None for a in links["candidate_address"])
    assert all("reference" in facts for facts in links["denue_evidence"])
    assert rows.iloc[1]["denue_support"]
    assert set(rows.iloc[1]["denue_sources"]) == set(links["candidate_id"])


def test_collage_mixed_level() -> None:
    rows = _evaluate(
        ENTRY
        | {
            "nom_estab": "Colegio Collage",
            "codigo_act": 611171,
            "nom_vial": "Alpiste",
            "numero_ext": "10121",
        },
        identity=("Instituto Collage", "PREESCOLAR", "08PJN0158C"),
        street="Alpiste 10121",
        imip=(
            {
                "direccion": "Alpiste 10121",
                "turno": "UNITARIA",
                "geometry": Point(36.7, 3),
            },
        ),
    )
    assert rows.iloc[1]["denue_support"]
    assert rows.iloc[1]["shift_comparison"] == "unknown"
    assert not rows.iloc[1]["correspondence"]
    assert rows.iloc[-1]["denue_correspondence"]
    assert not rows.iloc[-1]["correspondence"]
    assert not rows.iloc[-1]["denue_fallback"]


def test_repeated_observations_and_competing_premises() -> None:
    a = ENTRY | {"nom_vial": "Sol", "numero_ext": "1"}
    b = {"geometry": Point(302, 3), "nom_vial": "Sol", "numero_ext": "2"}
    for street, expected in (("Sol", []), ("Sol 2", ["2"])):
        rows = _evaluate(a, a, b, street=street)
        assert rows.iloc[2:]["denue_competition"].all()
        assert rows.loc[rows["denue_fallback"], "source_id"].tolist() == expected
        assert rows.iloc[2]["denue_rejection"] == "competing_premises"


def test_conflicts_at_short_range_and_unusable_point() -> None:
    rows = _evaluate(
        ENTRY | {"raz_social": "08DPR2571S VESPERTINO", "nom_vial": "Luna"},
        {"nom_vial": "Sol", "geometry": Point()},
        street="Sol",
        imip=({"direccion": "Sol", "geometry": Point(3, 3)},),
        spatial=((COVER, COVER | {"x": 3, "cvegeo": OTHER}), (), ()),
    )
    assert set(rows.iloc[2]["denue_conflicts"]) == {
        "code",
        "shift",
        "street",
        "different_blocks",
    }
    assert not rows.iloc[2]["denue_fallback"]
    assert not rows.iloc[1]["denue_support"]
    assert rows.iloc[-1]["denue_correspondence"]
    assert rows.iloc[-1]["point_rejection"] == "invalid"
    assert not rows.iloc[-1]["denue_fallback"]


def test_no_directory_match() -> None:
    rows = _evaluate({"nom_estab": "Otro"}, catalogue=ENTRY)
    assert rows["correspondence"].all()
    assert not rows["denue_support"].any()
