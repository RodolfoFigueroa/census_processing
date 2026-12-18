from pathlib import Path

import geopandas as gpd
import pandas as pd

import dagster as dg
from census_processing.ingestion.builder import InputGroup

SUFFIX_MAP = {"ent": "ent", "mun": "mun", "loc": "l", "ageb": "a", "mza": "m"}


def geometry_2020_assets(group: InputGroup) -> list[dg.AssetsDefinition]:
    return [_level_asset(group, level, suffix) for level, suffix in SUFFIX_MAP.items()]


def _level_asset(group: InputGroup, level: str, suffix: str) -> dg.AssetsDefinition:
    @dg.asset(
        key=["staging", "geometry", "2020", level],
        ins={"paths": dg.AssetIn(key=group.key)},
        io_manager_key="postgres_manager",
        metadata={"schema": "staging", "table": f"geometry_2020_{level}_prepared"},
        group_name="staging/geometry/2020",
    )
    def _asset(paths: dict[str, Path]) -> gpd.GeoDataFrame:
        frames: list[gpd.GeoDataFrame] = []
        for state, path in group.ordered_paths(paths).items():
            frame = gpd.read_file(f"/vsizip/{path}/{path.stem}/{state}{suffix}.shp")
            if frame.crs is None:
                msg = f"Missing CRS for state {state} level {level}"
                raise ValueError(msg)
            if level == "mza":
                frame = frame.query("AMBITO == 'Urbana'")
            frames.append(frame[["CVEGEO", "geometry"]])

        return (
            pd.concat(frames, ignore_index=True)
            .rename(columns={"CVEGEO": "cvegeo"})
            .to_crs("EPSG:6372")
        )

    return _asset
