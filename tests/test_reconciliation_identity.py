import geopandas as gpd
import pandas as pd
import pytest
from geopandas.testing import assert_geodataframe_equal
from shapely import Point

from census_processing.defs.assets.education.reconciliation.identity import counterparts
from census_processing.defs.assets.education.reconciliation.normalization import (
    EQUIVALENT,
    compare_names,
    school_name,
)
from census_processing.readers.formato_911 import KEY
from tests.formato_911_helpers import report


@pytest.mark.parametrize(
    ("first", "second", "reason"),
    [
        ("María  DE  Maéztu", "maria-de maeztu", "normalized"),
        ("Fco. I. Madero", "Francisco I Madero", "abbreviation"),
        ("Francisco I Madero", "Francisco J Madero", "alias_review"),
        ("Colegio Antares", "Instituto Antares", "prefix"),
        ("Mary Ann", "MARYANN", "normalized"),
        ("LATINOAMERICANO", "Latino Americano", "normalized"),
        ("Primaria Federalizada", "Mariano Jiménez", "generic"),
        ("Telesecundaria Federalizada", "Tarahumara", "generic"),
        ("Instituto Bilingüe Conetl", "Instituto Conetl", "descriptor"),
        ("Benito Juárez García", "Benito Juárez", "shortened"),
        ("Secundaria Técnica No. 033", "Secundaria Técnica 33", "numbered"),
        ("Patria I", "Patria 1", "numbered"),
        ("Patria I", "Patria II", "number_conflict"),
        ("Estatal 3002", "Estatal 3012", "number_conflict"),
        ("Zaragoza 2038", "Zaragoza 2413", "number_conflict"),
        ("Estatal 33", "Técnica 33", "qualifier_conflict"),
        ("Primaria Zaragoza", "Secundaria Zaragoza", "level_conflict"),
        ("María de Maeztu", "María de Maetzu", "spelling"),
        ("Tayila", "Tayala", "spelling"),
        ("Madero", "Madro", "spelling"),
        ("Madero", "Maderoo", "spelling"),
        ("Sol", "Sal", "alias_review"),
        ("Francisco Madero", "Francisca Madera", "alias_review"),
        ("Maeztu 3002", "Maetzu 3012", "number_conflict"),
    ],
)
def test_names(first: str, second: str, reason: str) -> None:
    assert compare_names(first, second, same_service=True) == reason
    assert compare_names(second, first, same_service=True) == reason


def test_omitted_qualifier_and_spelling_change() -> None:
    report_name = "Secundaria por Cooperación 8360"
    other = "Escuela Secundaria Estatal por Coperacion 8360"
    assert compare_names(report_name, other, same_service=True) == "incomplete"
    assert compare_names(other, report_name, same_service=True) == "incomplete"
    assert compare_names(report_name, other, same_service=False) == "alias_review"
    for label, reason in [
        ("Técnica por Cooperación 8360", "qualifier_conflict"),
        ("Por Cooperación 8361", "number_conflict"),
        ("Por Cooperación Norte 8360", "alias_review"),
    ]:
        assert compare_names(label, other, same_service=True) == reason


def test_designations_without_code() -> None:
    assert school_name("Francisco I. Madero") == "FRANCISCO I MADERO"
    for left, right in [
        ("Escuela primaria", "Primaria"),
        ("3002", "3002"),
        ("Jardín de Niños", "Jardin de niños"),
        ("Tayila", "Tayala"),
        ("Benito Juárez", "Juárez"),
    ]:
        assert compare_names(left, right, same_service=False) not in EQUIVALENT


CCT = "08DST0041A"
NAME = "Secundaria Técnica 33"


@pytest.fixture
def reports() -> pd.DataFrame:
    return pd.DataFrame(
        [
            report(
                clavecct=CCT,
                cve_loc="080370001",
                n_cct=NAME,
                turno=shift,
                n_turno=named,
                periodo=period,
                nivel="SECUNDARIA",
                domicilio="Calle Sur",
            )
            for period in ("I2425", "I2526")
            for shift, named in [("01", "MATUTINO"), ("02", "VESPERTINO")]
        ]
    )


@pytest.fixture
def catalogue() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        {
            "cv_cct": CCT,
            "catalogue_year": [2024, 2025],
            "c_nombre": NAME,
            "tiponivelsub_c_servicion2": "SECUNDARIA",
            "inmueble_c_vialidad_principal": "Calle Norte",
            "c_turno_1": "1 - MATUTINO",
            "c_turno_2": "2 - VESPERTINO",
        },
        geometry=pd.Series([None, Point()]),
        crs=6372,
    )


@pytest.fixture
def imip() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        {
            "clave": CCT,
            "edition": "2025-2026",
            "layer": "Secundarias_2025-2026",
            "source_record": [1, 2, 3],
            "nombre": "Secundaria técnica No. 033",
            "nivel": "SECUNDARIA",
            "turno": ["MATUTINO", "VESPERTINO", "UNITARIA"],
            "direccion": "Calle Oriente",
        },
        geometry=[Point(1, 1)] * 3,
        crs=6372,
    )


def test_real_observations_per_shift(
    reports: pd.DataFrame,
    catalogue: gpd.GeoDataFrame,
    imip: gpd.GeoDataFrame,
) -> None:
    rows = counterparts(reports, catalogue, imip)
    assert rows.crs == 6372
    assert len(rows) == 20
    assert not rows.duplicated([*KEY, "candidate_id"]).any()
    assert rows.groupby(KEY)["paired"].sum().eq(1).all()
    assert rows[rows["paired"]].groupby("periodo")[
        "candidate_id"
    ].first().to_dict() == {"I2425": f"sep/2024/{CCT}", "I2526": f"sep/2025/{CCT}"}
    sep = rows[rows["source"] == "sep"]
    assert sep["correspondence"].all()
    assert (sep.geometry.isna() | sep.geometry.is_empty).all()
    assert sep["inmueble_c_vialidad_principal"].eq("Calle Norte").all()
    municipal = rows[rows["source"] == "imip"]
    assert municipal["name_comparison"].eq("numbered").all()
    assert municipal["source_name"].eq("Secundaria técnica No. 033").all()
    assert municipal["n_cct"].eq(NAME).all()
    assert municipal["shift_comparison"].value_counts().to_dict() == {
        "matching": 4,
        "different": 4,
        "unknown": 4,
    }
    matching = municipal[municipal["correspondence"]]
    assert len(matching) == 4
    assert matching["source_shift"].eq(matching["n_turno"]).all()
    assert matching["candidate_id"].nunique() == 2
    reordered = counterparts(reports.iloc[::-1], catalogue.iloc[::-1], imip.iloc[::-1])
    order = [*KEY, "candidate_id"]
    assert_geodataframe_equal(
        rows.sort_values(order, ignore_index=True),
        reordered.sort_values(order, ignore_index=True),
    )


@pytest.mark.parametrize("label", [None, pd.NA, "Sin nombre", "Escuela secundaria"])
def test_incomplete_identity_and_competition(
    reports: pd.DataFrame,
    catalogue: gpd.GeoDataFrame,
    imip: gpd.GeoDataFrame,
    label: object,
) -> None:
    report_frame = reports.iloc[:1]
    municipal = imip.iloc[:1].assign(nombre=pd.Series([label]))
    rows = counterparts(report_frame, catalogue.iloc[:0], municipal)
    assert rows["correspondence"].item()
    alternatives = imip.iloc[:2].assign(
        turno="MATUTINO", nombre=pd.Series([label, "Secundaria Técnica 39"])
    )
    rows = counterparts(report_frame, catalogue.iloc[:0], alternatives)
    assert rows["ambiguous"].all()
    assert rows["name_comparison"].iloc[1] == "number_conflict"
    assert not rows["correspondence"].any()
    assert rows["candidate_id"].nunique() == 2


def test_no_identity_from_report_key(
    reports: pd.DataFrame,
    catalogue: gpd.GeoDataFrame,
    imip: gpd.GeoDataFrame,
) -> None:
    rows = counterparts(reports, catalogue.iloc[:0], imip.assign(clave=None))
    assert rows.empty
    assert rows.crs == 6372
    rows = counterparts(
        reports.assign(n_cct="Tayila"),
        catalogue.assign(c_nombre="Antares"),
        imip.assign(nivel="PRIMARIA", nombre="Tayala"),
    )
    assert not rows["correspondence"].any()
    assert rows["name_comparison"].eq("alias_review").all()
    assert rows["level_match"].eq(rows["source"].eq("sep")).all()


def test_generic_report_with_competing_sources(
    reports: pd.DataFrame,
    catalogue: gpd.GeoDataFrame,
    imip: gpd.GeoDataFrame,
) -> None:
    report_frame = reports.iloc[:1].assign(n_cct="Escuela secundaria")
    sep = catalogue.drop(columns=["c_turno_1", "c_turno_2"])
    rows = counterparts(report_frame, sep, imip.iloc[:1])
    assert rows["correspondence"].all()
    rows = counterparts(report_frame, sep, imip.iloc[:1].assign(nombre="Técnica 34"))
    assert rows["competing_identity"].all()
    assert not rows["correspondence"].any()
