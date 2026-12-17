"""Offline batch reads and independent face and school comparisons."""

import json
from unittest.mock import Mock, patch

import geopandas as gpd
import pandas as pd
import pytest
from shapely import Point, set_srid
from sqlalchemy.engine import Connection

from census_processing.defs.assets.education.reconciliation.addresses import (
    Address,
    screen_points,
    structured_street,
)
from census_processing.defs.assets.education.reconciliation.assets import (
    load_spatial_facts,
)
from census_processing.defs.assets.education.reconciliation.evidence import (
    site_evidence,
)
from census_processing.readers.formato_911 import KEY

BLOCK = "0803700016735001"
OTHER = "0803700016735002"
STREET = "Irma Ferriz de Reyes Estrada"
SCHOOL = "Guillermo Ronquillo Revuelta"
IMIP = {
    "periodo": "I2526",
    "clavecct": "08DPR2524H",
    "turno": "01",
    "nivel": "PRIMARIA",
    "cve_loc": BLOCK[:9],
    "n_cct": SCHOOL,
    "source": "imip",
    "paired": False,
    "candidate_id": "imip/2025/Primaria/1",
    "source_name": SCHOOL,
    "correspondence": True,
    "domicilio": f"Calle {STREET}",
    "direccion": f"{STREET} y Rincón del Centro",
    "geometry": Point(2, 3),
}
COVER = {
    "x": 2,
    "y": 3,
    "cvegeo": BLOCK,
    "relation": "covered",
    "interior": True,
    "inside_municipality": True,
    "boundary_distance_m": 0,
}
FACE = {"cvegeo": BLOCK, "cveft": 1, "nomvial": STREET, "tipovial": "Calle"}
SERVICE = {
    "cvegeo": BLOCK,
    "geografico": "Escuela",
    "condicion": "En Operación",
    "tipo": "Primaria",
    "nomserv": f"Escuela Primaria Federal {SCHOOL}",
    "cve_serv": 1,
}


def _rows(*rows: dict) -> gpd.GeoDataFrame:
    return screen_points(gpd.GeoDataFrame(list(rows), geometry="geometry", crs=6372))


def test_batch_cardinality() -> None:
    entry = IMIP | {
        "source": "sep",
        "paired": True,
        "candidate_id": "sep/2025/08DPR2524H",
        "inmueble_c_vialidad_principal": STREET,
        "geometry": set_srid(Point(2, 3, 4), 6372),
    }
    rows = _rows(IMIP, entry, IMIP | {"turno": "02"}, entry | {"turno": "02"})
    faces = [FACE | {"cveft": i} for i in range(1, 5)]
    with patch.object(
        pd,
        "read_sql",
        side_effect=[
            pd.DataFrame([COVER]),
            pd.DataFrame(faces),
            pd.DataFrame([SERVICE, SERVICE]),
        ],
    ) as read:
        result = site_evidence(rows, *load_spatial_facts(Mock(spec=Connection), rows))
    spatial, streets, services = read.call_args_list
    assert json.loads(spatial.kwargs["params"]["points"]) == [{"x": 2, "y": 3}]
    sql = spatial.args[0]
    for term in (
        "geometry_2020_mun",
        "geometry_2020_mza",
        "ST_Covers",
        "ST_Contains",
        "ST_Touches",
        "ST_DWithin(f.geometry, p.geom, 100)",
        "ST_DWithin(b.geometry, p.geom, 10)",
    ):
        assert term in sql
    assert "mg_2020_fm" in streets.args[0]
    assert "mg_2020_sip" in services.args[0]
    assert (
        streets.kwargs["params"]
        == services.kwargs["params"]
        == {"keys": json.dumps([BLOCK])}
    )
    assert len(result[KEY].drop_duplicates()) == 2
    assert result[[*KEY, "candidate_id"]].equals(rows[[*KEY, "candidate_id"]])
    assert result.geometry.equals(rows.geometry)
    assert result["campus_count"].eq(2).all()
    assert result["campus_qualified"].all()
    assert not result["competing_campus"].any()
    assert result["principal_face"].all()
    assert result["direct_faces"].map(len).eq(4).all()
    municipal = result.iloc[0]
    assert municipal["missing_cross_face"]
    assert municipal["face_interpretation_count"] == 0
    assert municipal["face_readings"][1] == ("principal_first", True, False)
    assert municipal["face_readings"][2] == ("principal_second", False, True)


def test_missing_point() -> None:
    rows = _rows(IMIP | {"geometry": None})
    empty = pd.DataFrame(columns=["cvegeo"])
    with patch.object(pd, "read_sql", return_value=empty) as read:
        result = site_evidence(rows, *load_spatial_facts(Mock(spec=Connection), rows))
    assert read.call_args_list[0].kwargs["params"] == {"points": "[]"}
    assert result["inside_municipality"].isna().all()
    assert result["point_rejection"].eq("missing").all()


@pytest.mark.parametrize(
    "covers",
    [
        [],
        [COVER | {"interior": False}],
        [COVER, COVER | {"cvegeo": "0803700026735001"}],
        [COVER | {"cvegeo": BLOCK[:13]}],
    ],
)
def test_not_strict(covers: list[dict]) -> None:
    row = site_evidence(
        _rows(IMIP), pd.DataFrame(covers), pd.DataFrame([FACE]), pd.DataFrame([SERVICE])
    ).iloc[0]
    assert row["cover_count"] == len(covers)
    assert pd.isna(row["block_key"])
    assert pd.isna(row["locality_match"])
    assert not row["principal_face"]
    assert row["campus_count"] == 0
    assert row["correspondence"]


def test_foreign_locality() -> None:
    row = site_evidence(
        _rows(IMIP | {"cve_loc": "080370002"}),
        pd.DataFrame([COVER]),
        pd.DataFrame(),
        pd.DataFrame([SERVICE]),
    ).iloc[0]
    assert row["block_key"] == BLOCK
    assert not row["locality_match"]
    assert row["campus_count"] == 1
    assert not row["campus_qualified"]


@pytest.mark.parametrize("relation", ["adjacent", "nearby", "across_street"])
def test_surrounding_campus_needs_street(relation: str) -> None:
    blocks = [COVER | {"relation": relation, "distance_m": 4.4, "interior": False}]
    if relation != "nearby":
        blocks.append(COVER | {"cvegeo": OTHER})
    rows = _rows(IMIP, IMIP | {"turno": "02", "domicilio": "Calle Luna"})
    result = site_evidence(
        rows, pd.DataFrame(blocks), pd.DataFrame([FACE]), pd.DataFrame([SERVICE])
    )
    assert not result["principal_face"].any()
    assert result["surrounding_face"].tolist() == [True, False]
    assert result["campus_qualified"].tolist() == [True, False]
    assert result["campus_count"].eq(0).all()


def test_limit_outside_faces() -> None:
    assert structured_street("5", "Calle") == Address("5", "CALLE")
    rows = _rows(IMIP | {"domicilio": "Retorno de Creel"})
    faces = pd.DataFrame(
        [FACE, FACE | {"cveft": 2, "nomvial": "de Creel", "tipovial": "Retorno"}]
    )
    for ids in [[1], [1, 2]]:
        blocks = pd.DataFrame(
            [COVER | {"relation": "face", "face_ids": ids, "distance_m": 95}]
        )
        row = site_evidence(rows, blocks, faces, pd.DataFrame()).iloc[0]
        assert row["surrounding_face"] == (2 in ids)
        assert not row["principal_face"]


@pytest.mark.parametrize(
    ("name", "historical"),
    [
        ("Secundaria Estatal 3002", "Escuela de Educación Secundaria Estatal 3002"),
        ("Secundaria Técnica 33", "Escuela Secundaria Técnica No. 033"),
    ],
)
def test_numbered_designations(name: str, historical: str) -> None:
    imip = IMIP | {"nivel": "SECUNDARIA", "n_cct": name, "source_name": name}
    school = SERVICE | {"tipo": "Secundaria", "nomserv": historical}
    services = [
        school,
        school | {"nomserv": "Escuela Secundaria Estatal 3012"},
        school | {"nomserv": "Escuela Secundaria Técnica 34"},
        school | {"geografico": "Biblioteca"},
        school | {"condicion": "Cerrada"},
        school | {"tipo": "Primaria"},
        school | {"cvegeo": BLOCK[:13]},
    ]
    rows = _rows(imip, imip | {"turno": "02", "correspondence": False})
    result = site_evidence(
        rows, pd.DataFrame([COVER]), pd.DataFrame(), pd.DataFrame(services)
    )
    assert result["campus_count"].tolist() == [1, 1]
    assert result.iloc[0]["campus_matches"][0]["designation"] == name.upper().replace(
        "É", "E"
    )
    assert result["campus_qualified"].tolist() == [True, False]
    assert result["face_reason"].eq("missing_faces").all()


def test_competition_by_report() -> None:
    rows = _rows(
        IMIP,
        IMIP | {"geometry": Point(8, 3), "candidate_id": "imip/2025/Primaria/2"},
        IMIP | {"turno": "02"},
    )
    blocks = pd.DataFrame([COVER, COVER | {"x": 8, "cvegeo": OTHER}])
    schools = pd.DataFrame([SERVICE, SERVICE | {"cvegeo": OTHER}])
    result = site_evidence(rows, blocks, pd.DataFrame(), schools)
    assert result["competing_campus"].tolist() == [True, True, False]
    assert result["campus_qualified"].tolist() == [False, False, True]


@pytest.mark.parametrize(
    ("face", "reason"),
    [
        (FACE | {"tipovial": "Av."}, "type_conflict"),
        (FACE | {"nomvial": "Irma Ferris de Reyes Estrada"}, "possible_variation"),
        (FACE | {"nomvial": "Oeste"}, "unrelated"),
    ],
)
def test_face_diagnosis(face: dict, reason: str) -> None:
    row = site_evidence(
        _rows(IMIP),
        pd.DataFrame([COVER]),
        pd.DataFrame([face]),
        pd.DataFrame([SERVICE]),
    ).iloc[0]
    assert row["face_reason"] == reason
    assert not row["principal_face"]
    assert row["campus_qualified"]


def test_conflict_same_exterior_and_reference_only() -> None:
    rows = _rows(
        IMIP | {"domicilio": "Paseo del Sur 3322", "direccion": "3322 Campo Grande"}
    )
    face = FACE | {"nomvial": "Campo Grande", "nomref1": "Paseo del Sur"}
    row = site_evidence(
        rows, pd.DataFrame([COVER]), pd.DataFrame([face]), pd.DataFrame([SERVICE])
    ).iloc[0]
    assert row["face_reason"] == "reference_only"
    assert row["reference_link"]
    assert not row["principal_face"]
    assert row["address_readings"][-1].report["street"] is False
    assert row["address_readings"][-1].report["exterior"] is True
    assert row["face_interpretation_count"] == 1


def test_multiple_splits_count_each_orientation_once() -> None:
    rows = _rows(IMIP | {"domicilio": "Sol", "direccion": "Sol y Luna y Sol"})
    faces = pd.DataFrame(
        [
            FACE | {"cveft": i, "nomvial": name}
            for i, name in enumerate(["Sol", "Luna y Sol", "Sol y Luna"])
        ]
    )
    row = site_evidence(rows, pd.DataFrame([COVER]), faces, pd.DataFrame()).iloc[0]
    assert row["face_interpretation_count"] == 2


def test_incompatible_qualifiers_are_not_repeated_support() -> None:
    schools = pd.DataFrame(
        [
            SERVICE,
            SERVICE | {"nomserv": f"Escuela Primaria Estatal {SCHOOL}"},
        ]
    )
    report = IMIP | {
        "n_cct": f"Primaria Estatal {SCHOOL}",
        "source_name": f"Primaria Estatal {SCHOOL}",
        "turno": "02",
    }
    rows = site_evidence(
        _rows(IMIP, report), pd.DataFrame([COVER]), pd.DataFrame(), schools
    )
    assert rows["campus_count"].tolist() == [2, 1]
    assert rows["competing_campus"].tolist() == [True, False]
    assert rows["campus_qualified"].tolist() == [False, True]
