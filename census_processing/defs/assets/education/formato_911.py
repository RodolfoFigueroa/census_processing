from pathlib import Path

import pandas as pd

import dagster as dg
from census_processing.defs.resources import PathResource
from census_processing.readers.formato_911 import EDITIONS, read_formato_911


@dg.asset(
    key=["staging", "education", "formato_911"],
    deps=[["input", "sep", "formato_911", e.year.replace("-", "_")] for e in EDITIONS],
    io_manager_key="postgres_manager",
    metadata={"schema": "staging", "table": "sep_formato_911_prepared"},
    group_name="staging/education",
)
def sep_formato_911_prepared(path_resource: PathResource) -> pd.DataFrame:
    """Stage both school years together."""
    reports = read_formato_911(Path(path_resource.in_path) / "sep")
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
