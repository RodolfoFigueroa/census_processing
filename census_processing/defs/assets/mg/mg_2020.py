from pathlib import Path

from cfc_dagster_utils.managers.postgres import FrameBatches

import dagster as dg
from census_processing.ingestion.builder import InputGroup
from census_processing.readers.mg import Layer, mg_batches


def mg_2020_assets(group: InputGroup) -> list[dg.AssetsDefinition]:
    return [
        _prepared(
            group,
            "fm",
            "National block faces (Frentes de Manzana) from Marco Geoestadístico 2020.",
        ),
        _prepared(
            group,
            "sip",
            "National service points (Servicios e Instalaciones Puntuales) from "
            "Marco Geoestadístico 2020.",
        ),
    ]


def _prepared(group: InputGroup, layer: Layer, description: str) -> dg.AssetsDefinition:
    @dg.asset(
        key=["staging", "mg", "2020", layer],
        ins={"paths": dg.AssetIn(key=group.key)},
        io_manager_key="postgres_manager",
        metadata={"schema": "staging", "table": f"mg_2020_{layer}_prepared"},
        group_name="staging/mg/2020",
        description=description,
    )
    def _asset(paths: dict[str, Path]) -> FrameBatches:
        return mg_batches(group.ordered_paths(paths), layer)

    return _asset
