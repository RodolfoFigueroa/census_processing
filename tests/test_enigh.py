from io import BytesIO
from pathlib import Path
from unittest.mock import MagicMock
from zipfile import ZipFile

import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import Point

import dagster as dg
from census_processing.defs.assets.income.income import income
from census_processing.defs.assets.income.survey import extract_enigh_census
from tests.azure_helpers import FakeAzure, input_assets

BLOBS = {
    "2018": "input/enigh/conjunto_de_datos_enigh_2018_ns_csv.zip",
    "2020": "input/enigh/conjunto_de_datos_enigh_ns_2020_csv.zip",
    "2022": "input/enigh/conjunto_de_datos_enigh_ns_2022_csv.zip",
}


@pytest.mark.parametrize(("year", "blob"), BLOBS.items())
def test_independent_editions(tmp_path: Path, year: str, blob: str) -> None:
    editions = input_assets(tmp_path, "enigh")
    asset = editions[f"input/enigh/{year}"]
    assert asset.group_names_by_key[asset.key] == "input/enigh"
    result = dg.materialize(
        list(editions.values()),
        resources={"azure_blob_storage": FakeAzure({blob: b"zip"})},
        selection=[asset.key],
    )
    path = result.output_for_node(asset.op.name)
    assert path == tmp_path / "data" / blob
    assert path.read_bytes() == b"zip"


def survey_zip(*, missing: str | None = None) -> bytes:
    households = pd.DataFrame(
        {
            "folioviv": range(1, 12),
            "foliohog": 1,
            "numren": 1,
            "ubica_geo": [1001, 1002, 1001, 1002, 1001] + [2001] * 5 + [3001],
            "ing_tri": [40, 10, 30, 20, 50, 900, 500, 700, 800, 600, 10000],
        }
    )
    tables = {
        "ingresos_jcf": pd.DataFrame({"wrong": [1]}),
        "viviendas": households[["folioviv", "ubica_geo"]],
        "ingresos": households[["folioviv", "foliohog", "numren", "ing_tri"]],
        "hogares": households[["folioviv", "foliohog"]].assign(conex_inte=1),
        "poblacion": households[["folioviv", "foliohog", "numren"]].assign(
            sexo=1, edad=30, edo_conyug=1, nivelaprob=2, inst_1=1, inst_6=0
        ),
    }
    buffer = BytesIO()
    with ZipFile(buffer, "w") as archive:
        for stem, table in tables.items():
            if stem != missing:
                name = f"conjunto_de_datos_{stem}_enigh_2020_ns"
                archive.writestr(
                    f"{name}/conjunto_de_datos/{name}.csv", table.to_csv(index=False)
                )
    return buffer.getvalue()


@pytest.mark.parametrize("missing", ["viviendas", "ingresos", "hogares", "poblacion"])
def test_required_member(tmp_path: Path, missing: str) -> None:
    path = tmp_path / "survey.zip"
    path.write_bytes(survey_zip(missing=missing))
    with pytest.raises(KeyError, match=f"_{missing}_enigh_2020_ns.csv"):
        extract_enigh_census(path)


def read_sql(
    sql: str, _conn: object, params: dict[str, str] | None = None
) -> pd.DataFrame:
    municipalities = {"A": ["01001", "01002"], "B": ["02001"]}
    if "FROM metropoli_2020" in sql:
        return pd.DataFrame({"cve_met": list(municipalities)})
    assert params is not None
    zone = params["zone"]
    if "FROM census_2020_mun" in sql:
        return pd.DataFrame({"cvegeo": municipalities[zone]})
    assert "FROM census_2020_ageb" in sql
    # A single AGEB with matching demographics in each metropolitan zone.
    return pd.DataFrame(
        [
            {
                "cvegeo": zone,
                "pobtot": 30,
                "p_15ymas": 30,
                "p_15ymas_f": 0,
                "p_15ymas_m": 30,
                "pob15_64": 30,
                "pob65_mas": 0,
                "p15ym_se": 0,
                "p15pri_in": 0,
                "p15pri_co": 30,
                "p15sec_in": 0,
                "p15sec_co": 0,
                "p18ym_pb": 0,
                "pder_imss": 30,
                "pafil_ipriv": 0,
                "p12ym_solt": 30,
                "p12ym_casa": 0,
                "p12ym_sepa": 0,
                "vph_inter": 30,
                "prom_ocup": 1,
            }
        ]
    )


@pytest.mark.parametrize(
    "outputs",
    [{"staging/2020/income"}, {"H"}, {"staging/2020/income", "H"}],
)
def test_income_by_zone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outputs: set[str]
) -> None:
    editions = input_assets(tmp_path, "enigh")
    monkeypatch.setattr(pd, "read_sql", read_sql)
    monkeypatch.setattr(
        gpd,
        "read_postgis",
        lambda *_args, params, **_kwargs: gpd.GeoDataFrame(
            {"cvegeo": [params["zone"]]}, geometry=[Point(-100, 20)], crs=4326
        ),
    )
    result = dg.materialize(
        [*editions.values(), income],
        resources={
            "azure_blob_storage": FakeAzure({BLOBS["2020"]: survey_zip()}),
            "postgres_resource": MagicMock(),
            "postgres_manager": dg.mem_io_manager,
        },
        selection=dg.AssetSelection.assets(*outputs).upstream(),
    )

    assert {
        event.asset_key.to_user_string()
        for event in result.get_asset_materialization_events()
        if event.asset_key
    } == {"input/enigh/2020", *outputs}
    steps = [e.step_key for e in result.get_step_success_events()]
    for op in (
        "extract_enigh_census",
        "process_income_df",
        "process_home_df",
        "process_pop_df",
    ):
        assert steps.count(f"income.{op}") == 1
    surveys = result.output_for_node("income.merge_dfs")
    for zone, incomes in {
        "A": [10, 20, 30, 40, 50],
        "B": [500, 600, 700, 800, 900],
    }.items():
        actual = surveys[zone].sort_values("Ingreso_orig")
        assert actual["Ingreso_orig"].tolist() == incomes
        assert actual["Ingreso"].tolist() == [1, 2, 3, 4, 5]

    if "staging/2020/income" in outputs:
        output = result.output_for_node("income", "income").set_index("cvegeo")
        assert output["income_pc"].to_dict() == {"A": 30, "B": 700}
        assert output["income"].to_dict() == {"A": 900, "B": 21000}
    if "H" in outputs:
        segregation = result.output_for_node("income", "H").set_index("cve_met")
        assert segregation["H"].to_dict() == {"A": 0, "B": 0}
    for key in income.keys:
        assert income.get_io_manager_key_for_asset_key(key) == "postgres_manager"
    assert income.metadata_by_key == {
        dg.AssetKey(["staging", "2020", "income"]): {
            "schema": "staging",
            "table": "income_2020_prepared",
        },
        dg.AssetKey("H"): {
            "schema": "staging",
            "table": "segregation_met_zone_prepared",
        },
    }
