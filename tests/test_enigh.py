from io import BytesIO
from pathlib import Path
from unittest.mock import MagicMock
from zipfile import ZipFile

import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import Point

import dagster as dg
from census_processing.defs.assets.income.survey import extract_enigh_census
from census_processing.ingestion.builder import build_assets
from census_processing.ingestion.single import READERS
from census_processing.input_manifest import DEFAULT_MANIFEST, load_manifest
from tests.azure_helpers import FakeAzure

BLOBS = {
    "2018": "input/enigh/conjunto_de_datos_enigh_2018_ns_csv.zip",
    "2020": "input/enigh/conjunto_de_datos_enigh_ns_2020_csv.zip",
    "2022": "input/enigh/conjunto_de_datos_enigh_ns_2022_csv.zip",
}


def enigh_assets(
    tmp_path: Path, manifest: Path = DEFAULT_MANIFEST
) -> list[dg.AssetsDefinition]:
    files = tuple(file for file in load_manifest(manifest) if file.dataset == "enigh")
    return build_assets(files, READERS, project_root=tmp_path, manifest_path=manifest)


def test_independent_editions(tmp_path: Path) -> None:
    *editions, income = enigh_assets(tmp_path)
    assert {asset.key.to_user_string() for asset in editions} == {
        f"input/enigh/{year}" for year in BLOBS
    }
    assert income.keys == {
        dg.AssetKey(["staging", "income", "2020"]),
        dg.AssetKey(["staging", "segregation", "2020"]),
    }
    result = dg.materialize(
        editions,
        resources={
            "azure_blob_storage": FakeAzure(
                {blob: blob.encode() for blob in BLOBS.values()}
            )
        },
    )
    for asset in editions:
        assert asset.group_names_by_key[asset.key] == "input/enigh"
        blob = BLOBS[asset.key.path[-1]]
        path = result.output_for_node(asset.op.name)
        assert path.is_absolute()
        assert path == tmp_path / "data" / blob
        assert path.read_bytes() == blob.encode()


def test_later_survey_does_not_change_income(tmp_path: Path) -> None:
    manifest = tmp_path / "inputs.toml"
    extra = """
[datasets.enigh.editions.2024]
source_url = "unknown"
file = "enigh/new.zip"
"""
    manifest.write_text(DEFAULT_MANIFEST.read_text() + extra)
    *editions, income = enigh_assets(tmp_path, manifest)
    assert {asset.key.to_user_string() for asset in editions} == {
        "input/enigh/2018",
        "input/enigh/2020",
        "input/enigh/2022",
        "input/enigh/2024",
    }
    for key in income.keys:
        assert {dep.to_user_string() for dep in income.asset_deps[key]} == {
            "input/enigh/2020",
            "census/2020/ageb",
            "geometry/2020/ageb",
            "census/2020/mun",
            "geo_unit/2020/mun",
            "metropoli/2020",
        }

    manifest.write_text(manifest.read_text() + 'reader = "enigh"\n')
    with pytest.raises(
        ValueError, match=r"input/enigh/2024.*requires input/enigh/2020"
    ):
        enigh_assets(tmp_path, manifest)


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
    [
        {"staging/income/2020"},
        {"staging/segregation/2020"},
        {"staging/income/2020", "staging/segregation/2020"},
    ],
)
def test_income_by_zone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outputs: set[str]
) -> None:
    *editions, income = enigh_assets(tmp_path)
    monkeypatch.setattr(pd, "read_sql", read_sql)
    monkeypatch.setattr(
        gpd,
        "read_postgis",
        lambda *_args, params, **_kwargs: gpd.GeoDataFrame(
            {"cvegeo": [params["zone"]]}, geometry=[Point(-100, 20)], crs=4326
        ),
    )
    result = dg.materialize(
        [*editions, income],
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

    if "staging/income/2020" in outputs:
        output = result.output_for_node("income", "income").set_index("cvegeo")
        assert output["income_pc"].to_dict() == {"A": 30, "B": 700}
        assert output["income"].to_dict() == {"A": 900, "B": 21000}
    if "staging/segregation/2020" in outputs:
        segregation = result.output_for_node("income", "H").set_index("cve_met")
        assert segregation["H"].to_dict() == {"A": 0, "B": 0}
    for key in income.keys:
        assert income.get_io_manager_key_for_asset_key(key) == "postgres_manager"
    assert income.metadata_by_key == {
        dg.AssetKey(["staging", "income", "2020"]): {
            "schema": "staging",
            "table": "income_2020_prepared",
        },
        dg.AssetKey(["staging", "segregation", "2020"]): {
            "schema": "staging",
            "table": "segregation_met_zone_prepared",
        },
    }
