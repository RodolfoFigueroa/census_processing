from pathlib import Path

import geopandas as gpd
import pandas as pd

import dagster as dg


@dg.asset(
    key=["staging", "centroids", "historical"],
    ins={"centroid_dir": dg.AssetIn(key=["input", "centroids", "historical"])},
    metadata={
        "schema": "staging",
        "table": "centroids_historical_prepared",
    },
    io_manager_key="postgres_manager",
    group_name="staging/centroids",
)
def centroids(centroid_dir: Path) -> gpd.GeoDataFrame:
    out: list[gpd.GeoDataFrame] = [
        gpd.read_file(path).assign(cve_met=path.stem)[["cve_met", "geometry"]]
        for path in centroid_dir.glob("*.gpkg")
    ]
    return pd.concat(out).pipe(
        lambda df: gpd.GeoDataFrame(df, crs=out[0].crs, geometry="geometry")
    )
