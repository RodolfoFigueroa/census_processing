from pathlib import Path

import pandas as pd

import dagster as dg
from census_processing.readers.conapo import read_conapo_archive


@dg.asset(
    key=["staging", "conapo", "mun"],
    ins={"archive": dg.AssetIn(key=["input", "conapo"])},
    io_manager_key="postgres_manager",
    metadata={"schema": "staging", "table": "conapo_mun_prepared"},
    group_name="staging/conapo",
)
def conapo_mun_prepared(archive: Path) -> pd.DataFrame:
    return read_conapo_archive(archive)
