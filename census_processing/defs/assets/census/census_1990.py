import io
from pathlib import Path

import pandas as pd
from cfc_dagster_utils.utils import cast_all_columns_to_numeric

import dagster as dg


@dg.asset(
    key=["staging", "census", "1990"],
    ins={"census_file": dg.AssetIn(key=["input", "census", "1990"])},
    io_manager_key="postgres_manager",
    metadata={"schema": "staging", "table": "census_1990"},
    group_name="staging/census",
)
def census_1990(census_file: Path) -> pd.DataFrame:
    s = census_file.read_text(encoding="latin1")

    # Manual corrections for specific formatting issues in the raw data
    s = (
        s.replace('" T"	" DEL NA"', '"T DEL NA"')
        .replace('"Z"	" CRUZ"', '"Z CRUZ"')
        .replace('"Y"	", LA"', '"Y, LA"')
        .replace('"D"	", LA"', '"D, LA"')
        .replace('"U"	", LA"', '"U, LA"')
        .replace('"LL"	", LA"', '"LL, LA"')
    )

    return (
        pd.read_csv(io.StringIO(s), encoding="latin1", sep="\t")
        .drop(columns=["longitud", "latitud", "altitud"])
        .assign(
            cvegeo=lambda df: (
                df["entidad"].astype(str).str.zfill(2)
                + df["mun"].astype(str).str.zfill(3)
                + df["loc"].astype(str).str.zfill(4)
            )
        )
        .drop(columns=["entidad", "mun", "loc"])
        .replace("*", pd.NA)
        .pipe(
            lambda df: cast_all_columns_to_numeric(
                df, ignore=["cvegeo", "nom_ent", "nom_mun", "nom_loc"]
            )
        )
    )
