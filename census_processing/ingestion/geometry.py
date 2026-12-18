"""Share the national 2020 archive collection across geometry and MG layers."""

import dagster as dg
from census_processing.defs.assets.geometry.geometry_2020 import geometry_2020_assets
from census_processing.defs.assets.mg.mg_2020 import mg_2020_assets
from census_processing.ingestion.builder import EditionReader, InputGroup


def _geometry(group: InputGroup) -> list[dg.AssetsDefinition]:
    if group.dataset != "geometry" or group.edition != "2020":
        msg = f"{group.key.to_user_string()}: expected geometry edition 2020"
        raise ValueError(msg)
    group.require_states()
    return [*geometry_2020_assets(group), *mg_2020_assets(group)]


READERS = {"geometry": EditionReader(_geometry, shape="collection")}
