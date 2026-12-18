from pathlib import Path

import pandas as pd

import dagster as dg
from census_processing.ingestion.builder import InputGroup
from census_processing.readers.census import load_census


def census_ingest_factory(group: InputGroup) -> list[dg.AssetsDefinition]:
    if group.dataset != "census" or group.edition not in ("2010", "2020"):
        msg = f"{group.key.to_user_string()}: expected census edition 2010 or 2020"
        raise ValueError(msg)
    group.require_states()
    year = int(group.edition)

    @dg.asset(
        key=["ingest", "census", group.edition],
        ins={"paths": dg.AssetIn(key=group.key)},
        io_manager_key="postgres_manager",
        metadata={"schema": "ingest", "table": f"census_{year}"},
        group_name=f"ingest/census/{year}",
    )
    def _asset(paths: dict[str, Path]) -> pd.DataFrame:
        return load_census(group.ordered_paths(paths), year)

    return [_asset]
