from pathlib import Path

import pandas as pd

import dagster as dg
from census_processing.readers.census import load_census


def census_ingest_factory(year: int) -> dg.AssetsDefinition:
    @dg.asset(
        key=["ingest", str(year), "census"],
        ins={"census_dir": dg.AssetIn(key=["input", str(year), "demography"])},
        io_manager_key="postgres_manager",
        metadata={"schema": "ingest", "table": f"census_{year}"},
        group_name=f"ingest/{year}/census",
    )
    def _asset(census_dir: Path) -> pd.DataFrame:
        return load_census(census_dir, year)

    return _asset


census_2010 = census_ingest_factory(2010)
census_2020 = census_ingest_factory(2020)
