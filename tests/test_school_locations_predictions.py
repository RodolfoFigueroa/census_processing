"""Independent prediction checks with synthetic reports and establishments."""

from pathlib import Path
from zipfile import ZipFile

import geopandas as gpd
import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from census_processing.school_locations import predictions
from census_processing.school_locations.denue import unique_exact
from tests.centros_trabajo_helpers import write_catalogue
from tests.formato_911_helpers import write_archive

MAY = "2025_05"
CCT = "08ABC0001A"


def _reports(**changes: str) -> pd.DataFrame:
    row = dict.fromkeys(predictions.SEP, "")
    row.update(
        periodo="I2526",
        turno="1",
        clavecct=CCT,
        nivel="PRIMARIA",
        position="cluster",
        localidad="0001",
        control="PÚBLICO",
        n_cct="COLEGIO RÍO, Campus 2",
        domicilio="Av.     Álamos Norte",
        inmueble_c_vialidad_principal="AVENIDA ALAMOS NORTE",
        inmueble_n_extnum="12",
        inmueble_n_intnum="3",
    )
    return pd.DataFrame([{**row, **changes}])


def _source(**changes: str) -> pd.DataFrame:
    row = dict.fromkeys(predictions.DENUE, "")
    row.update(
        id="31",
        clee="080281234",
        codigo_act="611122",
        nombre_act="sector público",
        nom_estab="Escuela Primaria Rio Campus 2",
        tipo_vial="Avenida",
        nom_vial="Álamos Norte",
        numero_ext="12",
        numero_int="3",
        cve_loc="0001",
        longitud="-106.1999123456789",
        latitud="31.6",
        edition=MAY,
    )
    return pd.DataFrame([{**row, **changes}])


def test_name_address_normalization_and_no_search_radius() -> None:
    reports = _reports().assign(longitud=-106.485, latitud=31.7465)
    decisions, evidence = predictions.predict(reports, _source(), MAY)
    assert decisions["status"].tolist() == ["unmatched", "proposed"]
    assert evidence["nom_estab"].item() == "Escuela Primaria Rio Campus 2"
    assert evidence["domicilio"].item() == "Av.     Álamos Norte"
    for key in ["id", "clee", "longitud", "latitud"]:
        assert decisions.loc[1, key] == _source().loc[0, key]


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"nom_vial": "Álamos Sur"}, "street_conflict"),
        ({"nom_vial": "SIN NOMBRE"}, "generic_street"),
        ({"numero_ext": "13"}, "ext_conflict"),
        ({"letra_ext": "A"}, "ext_conflict"),
        ({"numero_int": "4"}, "int_conflict"),
        ({"cve_loc": "0002"}, "locality_conflict"),
        ({"nombre_act": "sector privado"}, "sector_conflict"),
        ({"codigo_act": "611132"}, "incompatible_activity"),
        ({"nom_estab": "RIO CAMPUS 3"}, "no_candidate"),
        (
            {"nom_estab": "RIO CAMPUS 3", "raz_social": "RIO CAMPUS 2"},
            "establishment_name_conflict",
        ),
        ({"nom_estab": "RIO CAMPUS 2 08BCD0002A"}, "printed_identifier"),
        ({"latitud": ""}, "missing_point"),
    ],
)
def test_name_address_abstains(changes: dict[str, str], reason: str) -> None:
    results, _ = predictions.predict(_reports(), _source(**changes), MAY)
    assert results.loc[1, "reason"] == reason
    assert results.loc[1, "id"] == results.loc[1, "longitud"] == ""


def test_generic_and_shared_names() -> None:
    results, _ = predictions.predict(
        _reports(n_cct="Escuela primaria"), _source(nom_estab="Escuela primaria"), MAY
    )
    assert results.loc[1, "reason"] == "generic_name"
    sources = pd.concat(
        [_source(), _source(id="32"), _source(id="33", numero_ext="23")]
    )
    results, cases = predictions.predict(_reports(), sources, MAY)
    assert results.loc[1, "status"] == "competing"
    assert cases["status"].tolist() == ["competing", "competing", "rejected"]
    assert cases.loc[2, "reason"] == "ext_conflict"


@pytest.mark.parametrize("number", ["0", "S/N", "Sin número", ""])
def test_absent_exterior_evidence(number: str) -> None:
    decisions, _ = predictions.predict(_reports(), _source(numero_ext=number), MAY)
    assert decisions.loc[1, "status"] == "proposed"


@pytest.mark.parametrize("code", ["611171", "611172"])
@pytest.mark.parametrize(
    ("name", "service"),
    [
        (f"Rio Campus 2 {CCT}", "mixed_unsupported"),
        ("Primaria Rio Campus 2", "mixed_unsupported"),
        (f"Primaria Rio Campus 2 {CCT}", "mixed_service_review"),
    ],
)
def test_mixed_needs_identifier_and_service_for_review(
    code: str, name: str, service: str
) -> None:
    results, cases = predictions.predict(
        _reports(), _source(nom_estab=name, codigo_act=code), MAY
    )
    assert set(cases["service"]) == {service}
    assert results["id"].eq("").all()


def test_exact_replay_separates_occurrences_from_other_service_evidence() -> None:
    compatible = _source(nom_estab=f"CLAVE{CCT.lower()}", numero_ext="55")
    incompatible = _source(id="32", nom_estab=CCT, codigo_act="611111")
    repeated = _source(id="33", nom_estab=f"{CCT} {CCT}")
    for sector, status in [
        (pd.concat([compatible, incompatible]), "proposed"),
        (repeated, "rejected"),
        (pd.concat([compatible, repeated]), "competing"),
        (incompatible, "rejected"),
    ]:
        results, cases = predictions.predict(_reports(), sector, MAY)
        assert results.loc[0, "status"] == status
        assert (
            results.loc[results["status"].eq("proposed"), "id"].tolist()
            == unique_exact(sector).query("nivel=='PRIMARIA'")["id"].tolist()
        )
        if status == "proposed":
            assert cases.loc[0, "address"] == "ext_conflict"
            assert cases.loc[1, "reason"] == "incompatible_activity"


def test_prediction_ignores_unrelated_attributes_and_preserves_points() -> None:
    reports = pd.concat([_reports(), _reports(turno="2")]).assign(
        published_geometry="original"
    )
    sector = _source(nom_estab=f"Río Campus 2 {CCT}")
    baseline, cases = predictions.predict(reports, sector, MAY)
    assert reports["published_geometry"].eq("original").all()
    assert "published_geometry" not in baseline
    changed = reports.iloc[::-1].assign(review="new decision", withheld_longitude=45)
    shuffled, new_cases = predictions.predict(
        changed, sector.assign(municipal_name="other"), MAY
    )
    assert_frame_equal(baseline, shuffled)
    assert_frame_equal(cases, new_cases)


def _synthetic_inputs(directory: Path) -> None:
    report = {
        "ENTIDAD": "08",
        "MUNICIPIO": "037",
        "LOCALIDAD": "0001",
        "CLAVECCT": CCT,
        "CONTROL": "PÚBLICO",
        "N_CCT": "COLEGIO RÍO CAMPUS 2",
        "DOMICILIO": "Av Álamos Norte",
    }
    for period, year in predictions.inventory.PAIRS.items():
        write_archive(directory, period, [report, report | {"TURNO": "2"}])
        write_catalogue(directory, year, [{"cv_cct": CCT, "inmueble_n_extnum": "12"}])
    source = _source(cve_ent="08", cve_mun="037").drop(columns="edition")
    geometry = gpd.points_from_xy(source["longitud"], source["latitud"], crs=4326)
    gpd.GeoDataFrame(source, geometry=geometry).to_file(directory / "sector.shp")
    for file in predictions.denue.ARCHIVES.values():
        path = directory / "denue" / file
        path.parent.mkdir(parents=True)
        with ZipFile(path, "w") as archive:
            for part in directory.glob("sector.*"):
                archive.write(part, part.name)


def test_freeze_excludes_withheld_sources(tmp_path: Path) -> None:
    _synthetic_inputs(tmp_path)
    municipal = tmp_path / "imip"
    municipal.mkdir()
    for revision, lon in [("before", -106.4), ("after", -106.3)]:
        (municipal / "schools.csv").write_text(
            f"clavecct,name,x,y\n{CCT},{revision},{lon},31.6\n"
        )
        predictions.freeze(tmp_path, tmp_path / revision)
    for filename in ["predictions.csv", "candidates.csv", "predictions.json"]:
        assert (tmp_path / "before" / filename).read_bytes() == (
            tmp_path / "after" / filename
        ).read_bytes()
    results = pd.read_csv(tmp_path / "before" / "predictions.csv", dtype=str)
    assert len(results) == 16
    assert results["status"].value_counts().to_dict() == {"proposed": 8, "unmatched": 8}
    assert not results.duplicated(
        [*predictions.formato_911.KEY, "method", "edition"]
    ).any()
