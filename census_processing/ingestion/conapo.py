import dagster as dg
from census_processing.defs.assets.conapo import conapo_mun_prepared
from census_processing.ingestion.builder import EditionReader, InputGroup


def conapo(group: InputGroup) -> list[dg.AssetsDefinition]:
    if group.dataset != "conapo" or group.edition is not None:
        msg = f"{group.key.to_user_string()}: conapo expects one unversioned dataset"
        raise ValueError(msg)
    return [conapo_mun_prepared]


READERS = {"conapo": EditionReader(conapo)}
