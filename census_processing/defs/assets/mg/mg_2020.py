from pathlib import Path

from cfc_dagster_utils.managers.postgres import FrameBatches

import dagster as dg
from census_processing.readers.mg import Layer, mg_batches


def _prepared(layer: Layer, description: str) -> dg.AssetsDefinition:
    @dg.asset(
        key=["staging", "2020", "mg", layer],
        ins={"geometry_dir": dg.AssetIn(key=["input", "2020", "geometry"])},
        io_manager_key="postgres_manager",
        metadata={"schema": "staging", "table": f"mg_2020_{layer}_prepared"},
        group_name="staging/2020/mg",
        description=description,
    )
    def _asset(geometry_dir: Path) -> FrameBatches:
        return mg_batches(geometry_dir, layer)

    return _asset


fm_prepared = _prepared(
    "fm", "National block faces (Frentes de Manzana) from Marco Geoestadístico 2020."
)
sip_prepared = _prepared(
    "sip",
    "National service points (Servicios e Instalaciones Puntuales) from "
    "Marco Geoestadístico 2020.",
)
