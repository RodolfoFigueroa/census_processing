from pathlib import Path

import geopandas as gpd
import pandas as pd

import dagster as dg
from census_processing.readers.centros_trabajo import read_catalogue


@dg.asset(
    key=["staging", "education", "centros_trabajo"],
    ins={
        "catalogue_2024": dg.AssetIn(key=["input", "sep", "catalogue", "2024"]),
        "catalogue_2025": dg.AssetIn(key=["input", "sep", "catalogue", "2025"]),
    },
    io_manager_key="postgres_manager",
    metadata={"schema": "staging", "table": "sep_centros_trabajo_prepared"},
    group_name="staging/education",
)
def sep_centros_trabajo_prepared(
    catalogue_2024: Path, catalogue_2025: Path
) -> gpd.GeoDataFrame:
    """Stage both catalogue editions, including entries without a point."""
    frames = []
    for year, path in ((2024, catalogue_2024), (2025, catalogue_2025)):
        frame = read_catalogue(path, year)
        if frames and (extra := set(frame.columns) - set(frames[0].columns)):
            msg = f"{path.name}: unexpected catalogue fields {sorted(extra)}"
            raise ValueError(msg)
        points = frame.geometry.dropna()
        dg.get_dagster_logger().info(
            "SEP %s: %s catalogue entries, %s points, %s entries sharing points",
            year,
            len(frame),
            len(points),
            points.duplicated(keep=False).sum(),
        )
        frames.append(frame)
    # Concatenating by column name fills unavailable fields in 2025 with nulls.
    catalogue = pd.concat(frames, ignore_index=True).drop(
        columns=["latitud", "longitud", "c_administrativa", "cv_administrativa"]
    )
    return gpd.GeoDataFrame(catalogue, geometry="geometry")
