"""Single-file historical inputs with edition-specific archive layouts."""

import dagster as dg
from census_processing.defs.assets.census.census_1990 import census_1990
from census_processing.defs.assets.geometry.geometry_1990.ageb import (
    load_1990_ageb_geometries,
)
from census_processing.defs.assets.geometry.geometry_1990.mun import (
    geometry_1990_ent,
    geometry_1990_mun,
)
from census_processing.defs.assets.geometry.geometry_2000.ageb import geometry_2000_ageb
from census_processing.defs.assets.geometry.geometry_2010 import geometry_2010_assets
from census_processing.defs.assets.scince.scince_1990 import scince_1990
from census_processing.defs.assets.scince.scince_2000 import scince_2000
from census_processing.ingestion.builder import EditionReader, InputGroup


def _reader(
    outputs: dict[tuple[str, str | None], tuple[dg.AssetsDefinition, ...]],
) -> EditionReader:
    def build(group: InputGroup) -> tuple[dg.AssetsDefinition, ...]:
        identity = (group.dataset, group.edition)
        if identity not in outputs:
            expected = [f"{dataset}/{edition}" for dataset, edition in outputs]
            msg = (
                f"{group.key.to_user_string()}: reader {group.files[0].reader!r} "
                f"requires one of {expected}"
            )
            raise ValueError(msg)
        return outputs[identity]

    return EditionReader(build)


READERS = {
    "census_1990": _reader({("census", "1990"): (census_1990,)}),
    "historical_scince": _reader(
        {("scince", "1990"): (scince_1990,), ("scince", "2000"): (scince_2000,)}
    ),
    "historical_geometry": _reader(
        {
            ("geometry_ageb", "1990"): (load_1990_ageb_geometries,),
            ("geometry_mun", "1990"): (geometry_1990_mun, geometry_1990_ent),
            ("geometry", "2000"): (geometry_2000_ageb,),
            ("geometry", "2010"): tuple(geometry_2010_assets),
        }
    ),
}
