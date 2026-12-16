from pathlib import Path

import geopandas as gpd

import dagster as dg
from census_processing.readers.imip import LEVELS, read_imip


@dg.asset(
    key=["staging", "education", "imip"],
    ins={level: dg.AssetIn(key=["input", "imip", level]) for level in LEVELS},
    io_manager_key="postgres_manager",
    metadata={"schema": "staging", "table": "imip_prepared"},
    group_name="staging/education",
)
def imip_prepared(
    preescolar: Path, primaria: Path, secundaria: Path
) -> gpd.GeoDataFrame:
    """Stage school locations from the Instituto Municipal de Investigación y
    Planeación de Ciudad Juárez (IMIP). Use SEP for enrollment.
    """
    return read_imip(
        {"preescolar": preescolar, "primaria": primaria, "secundaria": secundaria}
    )
