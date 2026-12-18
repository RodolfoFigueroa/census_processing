from pathlib import Path

import geopandas as gpd
import pandas as pd

import dagster as dg
from census_processing.ingestion.builder import InputGroup


def historical_centroids(group: InputGroup) -> list[dg.AssetsDefinition]:
    if group.dataset != "historical_centroids" or group.edition is not None:
        msg = f"{group.key.to_user_string()}: expected unversioned historical_centroids"
        raise ValueError(msg)

    @dg.asset(
        key=["staging", "centroids", "historical"],
        ins={"paths": dg.AssetIn(key=group.key)},
        metadata={"schema": "staging", "table": "centroids_historical_prepared"},
        io_manager_key="postgres_manager",
        group_name="staging/centroids",
    )
    def centroids(paths: dict[str, Path]) -> gpd.GeoDataFrame:
        frames = [
            gpd.read_file(path).assign(cve_met=member)[["cve_met", "geometry"]]
            for member, path in group.ordered_paths(paths).items()
        ]
        return gpd.GeoDataFrame(
            pd.concat(frames), crs=frames[0].crs, geometry="geometry"
        )

    return [centroids]
