from pathlib import Path

import geopandas as gpd

import dagster as dg
from census_processing.defs.resources import PathResource
from census_processing.readers.imip import ARCHIVES, read_imip


@dg.asset(
    key=["staging", "education", "imip"],
    deps=[["input", "imip", level] for level in ARCHIVES],
    io_manager_key="postgres_manager",
    metadata={"schema": "staging", "table": "imip_prepared"},
    group_name="staging/education",
)
def imip_prepared(path_resource: PathResource) -> gpd.GeoDataFrame:
    """Stage school locations from the Instituto Municipal de Investigación y
    Planeación de Ciudad Juárez (IMIP). Use SEP for enrollment.
    """
    return read_imip(Path(path_resource.in_path) / "imip")
