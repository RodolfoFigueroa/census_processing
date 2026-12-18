"""Build one staging asset per SEP product and one for the IMIP collection."""

from collections.abc import Callable
from pathlib import Path

import dagster as dg
from census_processing.defs.assets.education.centros_trabajo import (
    sep_centros_trabajo_prepared,
)
from census_processing.defs.assets.education.formato_911 import sep_formato_911_prepared
from census_processing.defs.assets.education.imip import imip_assets
from census_processing.ingestion.builder import DatasetReader, EditionReader, InputGroup


def _sep_reader(
    dataset: str,
    arguments: dict[str, str],
    prepare: Callable[[Path, Path], object],
) -> DatasetReader:
    def build(groups: tuple[InputGroup, ...]) -> list[dg.AssetsDefinition]:
        editions = {group.edition: group.key for group in groups}
        if groups[0].dataset != dataset or editions.keys() != arguments.keys():
            msg = (
                f"{groups[0].dataset}: {dataset} reader requires editions "
                f"{list(arguments)}, got {list(editions)}"
            )
            raise ValueError(msg)
        staging = dg.asset(
            key=["staging", "education", dataset.removeprefix("sep_")],
            ins={
                argument: dg.AssetIn(key=editions[edition])
                for edition, argument in arguments.items()
            },
            io_manager_key="postgres_manager",
            metadata={"schema": "staging", "table": f"{dataset}_prepared"},
            group_name="staging/education",
        )(prepare)
        return [staging]

    return DatasetReader(build)


READERS = {
    "sep_centros_trabajo": _sep_reader(
        "sep_centros_trabajo",
        {"2024": "catalogue_2024", "2025": "catalogue_2025"},
        sep_centros_trabajo_prepared,
    ),
    "sep_formato_911": _sep_reader(
        "sep_formato_911",
        {"2024_2025": "zip_2024_2025", "2025_2026": "zip_2025_2026"},
        sep_formato_911_prepared,
    ),
    "imip": EditionReader(imip_assets, shape="collection"),
}
