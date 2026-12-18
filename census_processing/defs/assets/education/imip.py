from pathlib import Path

import geopandas as gpd

import dagster as dg
from census_processing.ingestion.builder import InputGroup
from census_processing.readers.imip import LEVELS, read_imip


def imip_assets(group: InputGroup) -> list[dg.AssetsDefinition]:
    if group.dataset != "imip" or group.edition is not None:
        msg = f"{group.key.to_user_string()}: expected unversioned imip"
        raise ValueError(msg)
    if set(group.members) != set(LEVELS):
        msg = (
            f"{group.key.to_user_string()}: expected school levels {LEVELS}, "
            f"got {group.members}"
        )
        raise ValueError(msg)

    @dg.asset(
        key=["staging", "education", "imip"],
        ins={"archives": dg.AssetIn(key=group.key)},
        io_manager_key="postgres_manager",
        metadata={"schema": "staging", "table": "imip_prepared"},
        group_name="staging/education",
    )
    def imip_prepared(archives: dict[str, Path]) -> gpd.GeoDataFrame:
        """Stage IMIP school locations for Ciudad Juárez. Use SEP for enrollment."""
        paths = group.ordered_paths(archives)
        if len(set(paths.values())) != len(LEVELS):
            msg = f"{group.key.to_user_string()}: expected distinct school archives"
            raise ValueError(msg)
        return read_imip(paths)

    return [imip_prepared]
