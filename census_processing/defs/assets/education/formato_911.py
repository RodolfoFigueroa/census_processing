from pathlib import Path

import pandas as pd

import dagster as dg
from census_processing.readers.formato_911 import read_formato_911


@dg.asset(
    key=["staging", "education", "formato_911"],
    ins={
        "zip_2024_2025": dg.AssetIn(key=["input", "sep", "formato_911", "2024_2025"]),
        "zip_2025_2026": dg.AssetIn(key=["input", "sep", "formato_911", "2025_2026"]),
    },
    io_manager_key="postgres_manager",
    metadata={"schema": "staging", "table": "sep_formato_911_prepared"},
    group_name="staging/education",
)
def sep_formato_911_prepared(zip_2024_2025: Path, zip_2025_2026: Path) -> pd.DataFrame:
    """Stage both school years together."""
    reports = read_formato_911({"2024-2025": zip_2024_2025, "2025-2026": zip_2025_2026})
    cve_loc = (
        reports["entidad"].str.zfill(2)
        + reports["municipio"].str.zfill(3)
        + reports["localidad"].str.zfill(4)
    )
    reports.insert(0, "cve_loc", cve_loc)
    return reports.drop(
        columns=[
            "entidad",
            "n_entidad",
            "municipio",
            "n_municipi",
            "localidad",
            "n_localidad",
        ]
    )
