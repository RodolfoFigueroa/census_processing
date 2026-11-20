import tempfile
import zipfile
from pathlib import Path

import pandas as pd
from cfc_dagster_utils.resources import PostgresResource
from cfc_dagster_utils.utils import cast_all_columns_to_numeric

import dagster as dg
from census_processing.defs.resources import PathResource


def fix_folioviv(s: pd.Series) -> pd.Series:
    return s.astype(str).str.zfill(10)


@dg.op(
    ins={
        "met_zone": dg.In(dagster_type=str),
        "mun_2020_table": dg.In(dagster_type=dg.Nothing),
        "geo_unit_2020_mun_table": dg.In(dagster_type=dg.Nothing),
    }
)
def get_muns_from_zone(
    postgres_resource: PostgresResource,
    met_zone: str,
) -> list[str]:
    with postgres_resource.connect() as conn:
        df = pd.read_sql(
            """
            SELECT census_2020_mun.cvegeo FROM census_2020_mun
            INNER JOIN geo_unit_2020_mun
                USING (cvegeo)
            WHERE cve_met = %(zone)s
            """,
            conn,
            params={"zone": met_zone},
        )
    return df["cvegeo"].tolist()


stems = ["vivienda", "ingresos", "hogares", "poblacion"]


@dg.op(out={stem: dg.Out() for stem in stems})
def extract_enigh_census(
    path_resource: PathResource,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    year = 2020

    enigh_path = Path(path_resource.in_path) / "enigh"

    if year == "2018":
        zf_path = enigh_path / "conjunto_de_datos_enigh_2018_ns_csv.zip"
    else:
        zf_path = enigh_path / f"conjunto_de_datos_enigh_ns_{year}_csv.zip"

    out = []
    with (
        tempfile.TemporaryDirectory() as tmpdir,
        zipfile.ZipFile(zf_path, "r") as zf,
    ):
        zf.extractall(tmpdir)
        tmpdir_path = Path(tmpdir)

        for stem in stems:
            if stem == "vivienda" and year != "2018":
                stem = "viviendas"  # noqa: PLW2901

            if year == "2022":
                subdir_name = f"conjunto_de_datos_{stem}_enigh{year}_ns"
            else:
                subdir_name = f"conjunto_de_datos_{stem}_enigh_{year}_ns"

            fpath = next(
                (tmpdir_path / subdir_name / "conjunto_de_datos").glob(
                    "conjunto_de_datos_*.csv"
                )
            )
            out.append(pd.read_csv(fpath))

    return tuple(out)  # ty:ignore[invalid-return-type]


@dg.op
def process_fol_df(df_fol: pd.DataFrame, muns: list[str]) -> pd.DataFrame:
    return (
        df_fol[["folioviv", "ubica_geo"]]
        .assign(
            folioviv=lambda df: df["folioviv"].transform(fix_folioviv),
            ubica_geo=lambda df: df["ubica_geo"].astype(str).str.zfill(5),
        )
        .loc[lambda df: df["ubica_geo"].isin(muns)]
    )


@dg.op
def process_income_df(df_income: pd.DataFrame) -> pd.DataFrame:
    return (
        df_income[["folioviv", "foliohog", "numren", "ing_tri"]]
        .assign(folioviv=lambda df: df["folioviv"].transform(fix_folioviv))
        .pipe(
            lambda df: cast_all_columns_to_numeric(
                df, ignore=["folioviv"], prefer_integer=True
            )
        )
        .groupby(["folioviv", "foliohog", "numren"])
        .agg(sum)
        .reset_index()
        .rename(columns={"ing_tri": "Ingreso"}, errors="raise")
    )


@dg.op
def process_home_df(df_home: pd.DataFrame) -> pd.DataFrame:
    return (
        df_home[["folioviv", "foliohog", "conex_inte"]]
        .assign(folioviv=lambda df: df["folioviv"].transform(fix_folioviv))
        .pipe(
            lambda df: cast_all_columns_to_numeric(
                df, prefer_integer=True, ignore=["folioviv"]
            )
        )
        .rename(columns={"conex_inte": "ConexionInt"}, errors="raise")
        .assign(
            ConexionInt=lambda df: (
                df["ConexionInt"]
                .astype("category")
                .cat.rename_categories({1: "internet", 2: "no_internet"})
            ),
        )
    )


@dg.op
def process_pop_df(df_pop: pd.DataFrame) -> pd.DataFrame:
    return (
        df_pop[
            [
                "folioviv",
                "foliohog",
                "numren",
                "sexo",
                "edad",
                "edo_conyug",
                "nivelaprob",
                "inst_1",
                "inst_6",
            ]
        ]
        .replace(" ", pd.NA)
        .fillna(0)
        .assign(folioviv=lambda df: df["folioviv"].transform(fix_folioviv))
        .pipe(
            lambda df: cast_all_columns_to_numeric(
                df, prefer_integer=True, ignore=["folioviv"]
            )
        )
        .query("edad >= 15")
        .rename(
            columns={
                "sexo": "Sexo",
                "edad": "Edad",
                "nivelaprob": "Nivel",
                "inst_1": "SeguroIMSS",
                "inst_6": "SeguroPriv",
                "edo_conyug": "EstadoConyu",
            },
            errors="raise",
        )
        .assign(
            Sexo=lambda df: (
                df["Sexo"].astype("category").cat.rename_categories({1: "m", 2: "f"})
            ),
            Edad=lambda df: pd.cut(
                df["Edad"],
                bins=[15, 64, 200],
                labels=["p15_64", "p65mas"],
                include_lowest=True,
            ),
            Nivel=lambda df: pd.cut(
                df["Nivel"],
                bins=[-1, 0, 2, 3, 100],
                labels=["ninguno", "primaria", "secundaria", "posbasica"],
            ),
            SeguroIMSS=lambda df: (
                df["SeguroIMSS"]
                .astype("category")
                .cat.rename_categories({0: "no_imss", 1: "imss"})
            ),
            SeguroPriv=lambda df: (
                df["SeguroPriv"]
                .astype("category")
                .cat.rename_categories({0: "no_privado", 6: "privado"})
            ),
        )
    )


@dg.op
def merge_dfs(
    df_fol: pd.DataFrame,
    df_income: pd.DataFrame,
    df_home: pd.DataFrame,
    df_pop: pd.DataFrame,
) -> pd.DataFrame:
    return (
        df_fol.merge(df_pop, how="left")
        .merge(df_income, how="left")
        .merge(df_home, how="left")
        .reset_index(drop=True)
        .filter(
            [
                "Sexo",
                "Edad",
                "Nivel",
                "SeguroIMSS",
                "SeguroPriv",
                "ConexionInt",
                "Ingreso",
            ],
            axis="columns",
        )
        .assign(
            Ingreso_new=lambda df: pd.qcut(df["Ingreso"], 5, labels=list(range(1, 6))),
        )
        .rename(columns={"Ingreso": "Ingreso_orig"}, errors="raise")
        .rename(columns={"Ingreso_new": "Ingreso"}, errors="raise")
        .dropna(subset=["Ingreso"])
    )


@dg.graph
def load_survey(
    met_zone: str, mun_2020_table: None, geo_unit_2020_mun_table: None
) -> pd.DataFrame:
    muns = get_muns_from_zone(
        met_zone,
        mun_2020_table=mun_2020_table,
        geo_unit_2020_mun_table=geo_unit_2020_mun_table,
    )

    enigh_census_map = extract_enigh_census()

    df_folio = process_fol_df(enigh_census_map[0], muns)
    df_income = process_income_df(enigh_census_map[1])
    df_home = process_home_df(enigh_census_map[2])
    df_pop = process_pop_df(enigh_census_map[3])
    return merge_dfs(df_folio, df_income, df_home, df_pop)
