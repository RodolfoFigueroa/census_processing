from pathlib import Path

import geopandas as gpd
import pandas as pd

import dagster as dg
from census_processing.defs.resources import PathResource
from census_processing.readers.centros_trabajo import EDITIONS, read_catalogue


@dg.asset(
    key=["staging", "education", "centros_trabajo"],
    deps=[["input", "sep", "catalogue", str(year)] for year in EDITIONS],
    io_manager_key="postgres_manager",
    metadata={"schema": "staging", "table": "sep_centros_trabajo_prepared"},
    group_name="staging/education",
)
def sep_centros_trabajo_prepared(path_resource: PathResource) -> gpd.GeoDataFrame:
    """Stage both catalogue editions, including entries without a point."""
    directory = Path(path_resource.in_path) / "sep"
    frames = []
    for year, filename in EDITIONS.items():
        frame = read_catalogue(directory / filename, year)
        if frames and (extra := set(frame.columns) - set(frames[0].columns)):
            msg = f"{filename}: unexpected catalogue fields {sorted(extra)}"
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
