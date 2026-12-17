import geopandas as gpd
import pandas as pd
import pytest
from shapely import Point

from census_processing.defs.assets.education.reconciliation.addresses import (
    screen_points,
)
from census_processing.defs.assets.education.reconciliation.denue import (
    CodeToken,
    denue_candidates,
)
from census_processing.readers.formato_911 import KEY
from tests.formato_911_helpers import report


def directory(*records: dict[str, object]) -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        [
            {
                "edition": "2025_05",
                "id": i,
                "nom_estab": "República de Argentina",
                "raz_social": None,
                "codigo_act": 611122,
                "cve_ent": "08",
                "cve_mun": "037",
                "cve_loc": "0001",
                "geometry": None,
            }
            | fields
            for i, fields in enumerate(records)
        ],
        geometry="geometry",
        crs=6372,
    )


@pytest.fixture
def primary() -> pd.DataFrame:
    return pd.DataFrame(
        [
            report(
                clavecct="08DPR2572R",
                n_cct="República de Argentina",
                cve_loc="080370001",
                domicilio="Paseo del Sur",
            )
        ]
    )


def test_legal_code_and_multiple_field_hits(primary: pd.DataFrame) -> None:
    legal = "SEP (08dpr2572r)_08DPR2572R"
    label = "Escuela primaria federal República de Argentina turno matutino"
    rows = denue_candidates(
        primary,
        directory(
            {
                "id": 561486,
                "nom_estab": label,
                "raz_social": legal,
                "nom_v_e_1": "Paseo del Sur",
            },
            {"nom_estab": label + " 08DPR2572R", "raz_social": legal},
        ),
    )
    assert rows.crs == 6372
    assert rows["correspondence"].all()
    assert rows["code_match"].all()
    assert not rows.duplicated([*KEY, "candidate_id"]).any()
    assert len(rows) == 2
    row = rows.iloc[0]
    assert row["candidate_id"] == "denue/2025_05/561486"
    assert row["raz_social"] == legal
    assert row["nom_estab"] == label
    assert row["code_tokens"] == (
        CodeToken("raz_social", "08dpr2572r", "08DPR2572R"),
        CodeToken("raz_social", "08DPR2572R", "08DPR2572R"),
    )
    assert rows.iloc[1]["code_tokens"] == (
        CodeToken("nom_estab", "08DPR2572R", "08DPR2572R"),
        *row["code_tokens"],
    )
    assert row["nom_v_e_1"] == row["domicilio"]
    assert row["cve_loc"] == "080370001"
    assert row["denue_cve_loc"] == "0001"
    assert screen_points(rows)["point_rejection"].eq("missing").all()


def test_legal_school_contradiction_and_owner(primary: pd.DataFrame) -> None:
    code = "08DPR2572R"
    school = "Primaria Benito Juárez"
    rows = denue_candidates(
        primary,
        directory(
            {"nom_estab": code, "raz_social": school},
            {"nom_estab": school, "raz_social": code},
            {"nom_estab": f"Escuela primaria {code}", "raz_social": school},
            {"nom_estab": code, "raz_social": "Secretaría de Educación Pública"},
            {"nom_estab": code, "raz_social": "Sofía López"},
        ),
    )
    assert rows["code_conflict"].tolist() == [True, True, True, False, False]
    assert rows["code_match"].tolist() == [False, False, False, True, True]
    assert rows.iloc[:3]["source_name"].eq(school).all()
    assert rows.iloc[:3]["name_comparison"].eq("alias_review").all()


@pytest.mark.parametrize("matching_field", ["nom_estab", "raz_social"])
@pytest.mark.parametrize("code_field", ["nom_estab", "raz_social"])
def test_competing_school_names_with_one_code(
    primary: pd.DataFrame, matching_field: str, code_field: str
) -> None:
    labels: dict[str, object] = {}
    for field in ("nom_estab", "raz_social"):
        school = (
            "República de Argentina" if field == matching_field else "Benito Juárez"
        )
        code = " 08DPR2572R MATUTINO" if field == code_field else ""
        labels[field] = f"Primaria {school}{code}"
    row = denue_candidates(primary, directory(labels)).iloc[0]
    assert row["code_tokens"] == (CodeToken(code_field, "08DPR2572R", "08DPR2572R"),)
    assert row["code_conflict"]
    assert not row["code_match"]
    assert not row["correspondence"]
    assert row["designation_match"]
    assert row["name_field"] == matching_field
    assert row["source_name"] == labels[matching_field]


def test_spelling_variant_in_second_school_name(primary: pd.DataFrame) -> None:
    rows = denue_candidates(
        primary,
        directory(
            {
                "nom_estab": "Primaria República de Argentina",
                "raz_social": "Escuela Primaria República de Argetina 08DPR2572R MAT",
            }
        ),
    )
    assert rows["correspondence"].item()
    assert not rows["code_conflict"].item()


@pytest.mark.parametrize("number", ["3012", "3O12"])
def test_second_school_number_still_conflicts(
    primary: pd.DataFrame, number: str
) -> None:
    rows = denue_candidates(
        primary.assign(n_cct="Primaria Estatal 3003"),
        directory(
            {
                "nom_estab": f"Escuela Primaria Estatal {number} 08DPR2572R MAT",
                "raz_social": "Primaria Estatal 3003",
            }
        ),
    )
    assert rows["designation_match"].item()
    assert rows["code_conflict"].item()
    assert not rows["code_match"].item()


def test_bounded_only_and_disputed_codes(primary: pd.DataFrame) -> None:
    rows = denue_candidates(
        primary,
        directory(
            {"raz_social": "X08DPR2572R 08DPR2572R0 Á08DPR2572R 08DPR2572Rü"},
            {"raz_social": "08DPR2572R,08DPR2571S"},
            {"raz_social": "08DPR2572O"},
        ),
    )
    assert rows.iloc[0]["code_tokens"] == ()
    assert rows["code_conflict"].tolist() == [False, True, True]
    assert rows["code_match"].sum() == 0
    assert rows["designation_match"].all()
    assert rows.iloc[2]["code_tokens"][0].interpreted == "08DPR2572O"


@pytest.mark.parametrize(
    ("activity", "level"),
    [
        (611111, "PREESCOLAR"),
        ("611122", "PRIMARIA"),
        (611131, "SECUNDARIA"),
        (611142, "SECUNDARIA"),
        (611171, "MIXED"),
    ],
)
def test_scope_and_level(
    primary: pd.DataFrame, activity: int | str, level: str
) -> None:
    reports = primary.assign(nivel="PRIMARIA" if level == "MIXED" else level)
    entry: dict[str, object] = {
        "codigo_act": activity,
        "raz_social": "08DPR2572R MATUTINO",
    }
    rows = denue_candidates(
        reports,
        directory(
            entry,
            entry | {"cve_mun": "038"},
            entry | {"cve_ent": "09"},
            entry | {"edition": "2023_11"},
            {"codigo_act": "61112"},
            {"codigo_act": "6111220"},
            {"codigo_act": "61112x"},
            {"codigo_act": 611151},
        ),
    )
    assert rows["source_level"].item() == level
    assert rows["level_match"].item() == (level != "MIXED")
    assert rows["correspondence"].item() == (level != "MIXED")
    unrelated = denue_candidates(reports, directory({"nom_estab": "Colegio Antares"}))
    assert unrelated.empty
    assert unrelated.crs == 6372
    assert "candidate_id" in unrelated


def test_ambiguous_repair_and_missing_confirmation(primary: pd.DataFrame) -> None:
    reports = pd.concat(
        [primary.assign(clavecct=cct) for cct in ("08DPI2572R", "08DPL2572R")],
        ignore_index=True,
    )
    rows = denue_candidates(reports, directory({"raz_social": "08DP12572R"}))
    assert len(rows) == 2
    assert not rows["code_match"].any()
    assert all(tokens[0].interpreted is None for tokens in rows["code_tokens"])
    assert denue_candidates(
        primary,
        directory(
            {"nom_estab": "O8DPR2572R"}, {"nom_estab": "O8DPR2572R Colegio Antares"}
        ),
    ).empty


def test_shift_specific_evidence_and_unique_repair() -> None:
    reports = pd.DataFrame(
        [
            report(
                clavecct="08DST0060P",
                nivel="SECUNDARIA",
                n_cct="Secundaria Técnica 60",
                turno=number,
                n_turno=name,
                domicilio="Linaza 9970",
            )
            for number, name in [("1", "MATUTINO"), ("2", "VESPERTINO")]
        ]
    )
    places = directory(
        {
            "id": 623045,
            "nom_estab": "Escuela Secundaria Técnica 60 Matutino 08DST0060P",
        },
        {
            "id": 623003,
            "nom_estab": "Escuela Secundaria Técnica 60 Vespertino O8DST0060P",
        },
        {"nom_estab": "Técnica 60", "raz_social": "UNITARIA"},
        {"nom_estab": "Técnica 60 MATUTINO", "raz_social": "VESPERTINO"},
        {"nom_estab": "Técnica 60"},
    ).assign(
        codigo_act=611142,
        nom_vial="Linaza",
        numero_ext="9970",
        geometry=gpd.GeoSeries([Point(10, 20)] * 5, crs=6372),
    )
    rows = denue_candidates(reports, places)
    assert len(rows) == 10
    assert rows["shift_comparison"].tolist() == [
        "matching",
        "different",
        "different",
        "matching",
        *["unclear"] * 4,
        "absent",
        "absent",
    ]
    assert rows.loc[rows["correspondence"], ["id", "turno"]].to_numpy().tolist() == [
        [623045, "1"],
        [623003, "2"],
    ]
    assert rows.iloc[2]["code_tokens"] == (
        CodeToken("nom_estab", "O8DST0060P", "08DST0060P"),
    )
    assert rows.iloc[:4]["code_match"].all()


def test_distinct_estatal_schools_despite_shared_code() -> None:
    reports = pd.DataFrame(
        [
            report(
                clavecct="08EES0070C",
                n_cct="Secundaria Estatal 3003",
                n_turno="VESPERTINO",
            ),
            report(clavecct="08EES0126O", n_cct="Secundaria Estatal 3012"),
        ]
    ).assign(nivel="SECUNDARIA")
    places = directory(
        {
            "id": 627754,
            "nom_estab": "ESCUELA SECUNDARIA ESTATAL 3O03 TURNO VESPERTINO 08EES0070C",
            "raz_social": "ESCUELA SECUNDARIA ESTATAL 3003 TURNO VESPERTINO",
        },
        {
            "id": 627759,
            "nom_estab": "ESCUELA SECUNDARIA ESTATAL 3012 08EES0070C",
            "raz_social": "SECUNDARIA ESTATAL 3012",
        },
    ).assign(codigo_act=611132, nom_vial="Aguascalientes")
    rows = denue_candidates(reports, places)
    assert rows.loc[rows["correspondence"], "id"].tolist() == [627754]
    assert rows.iloc[0]["name_field"] == "raz_social"
    dispute = rows[rows["id"] == 627759]
    assert dispute["code_conflict"].all()
    assert not dispute["code_match"].any()
    assert dispute.loc[dispute["designation_match"], "clavecct"].item() == "08EES0126O"
    assert dispute["nom_vial"].eq("Aguascalientes").all()


def test_editions_per_establishment_and_dated_move(primary: pd.DataFrame) -> None:
    reports = pd.concat([primary, primary.assign(periodo="I2526")])
    places = directory(
        {"id": 1, "edition": "2024_11"},
        {"id": 1},
        {"id": 2, "edition": "2024_11"},
        {"id": 3},
        {"id": 4, "edition": "2024_11", "site_valid_until": "I2425"},
        {"id": 4, "site_valid_from": "I2526"},
    )
    rows = denue_candidates(reports, places)
    assert len(rows) == 12
    assert rows.loc[rows["periodo"].eq("I2526"), "predates_cycle"].all()
    assert rows["repeated"].sum() == 2
    assert rows.loc[~rows["date_compatible"], "id"].tolist() == [4, 4]
    counted = rows[rows["date_compatible"] & ~rows["repeated"]]
    assert len(counted) == 8
    assert not counted.duplicated([*KEY, "source_id"]).any()
    assert counted.loc[
        ~counted["preferred_edition"], ["periodo", "id"]
    ].to_numpy().tolist() == [["I2526", 2], ["I2425", 3]]
