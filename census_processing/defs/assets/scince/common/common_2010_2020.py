from pathlib import Path

import pandas as pd

import dagster as dg
from census_processing.ingestion.builder import InputGroup
from census_processing.readers.scince import SCINCE_LEVELS, load_scince


def scince_2010_2020_factory(group: InputGroup) -> list[dg.AssetsDefinition]:
    if group.dataset != "scince" or group.edition not in ("2010", "2020"):
        msg = f"{group.key.to_user_string()}: expected scince edition 2010 or 2020"
        raise ValueError(msg)
    group.require_states()
    return [_level_asset(group, int(group.edition), level) for level in SCINCE_LEVELS]


def _level_asset(group: InputGroup, year: int, level: str) -> dg.AssetsDefinition:
    @dg.asset(
        key=["ingest", "scince", str(year), level],
        ins={"paths": dg.AssetIn(key=group.key)},
        io_manager_key="postgres_manager",
        metadata={"schema": "ingest", "table": f"scince_{year}_{level}"},
        group_name=f"ingest/scince/{year}",
    )
    def _asset(paths: dict[str, Path]) -> pd.DataFrame:
        return load_scince(group.ordered_paths(paths), year, level)

    return _asset
