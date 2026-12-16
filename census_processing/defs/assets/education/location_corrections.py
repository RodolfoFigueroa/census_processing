from pathlib import Path

import geopandas as gpd

import dagster as dg
from census_processing.defs.resources import PathResource
from census_processing.readers.location_corrections import read_location_corrections


@dg.asset(
    key=["staging", "education", "location_corrections"],
    io_manager_key="postgres_manager",
    metadata={"schema": "staging", "table": "location_corrections_prepared"},
    group_name="staging/education",
)
def location_corrections_prepared(path_resource: PathResource) -> gpd.GeoDataFrame:
    """Stage reviewed location exceptions by report key."""
    return read_location_corrections(
        Path(path_resource.config_path) / "education" / "location_corrections.csv"
    )
