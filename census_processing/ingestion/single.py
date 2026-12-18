"""Single-file readers with fixed analytical outputs."""

import dagster as dg
from census_processing.defs.assets.income.income import income
from census_processing.defs.assets.mesh import meshes
from census_processing.defs.assets.metropoli import load_metropoli_df
from census_processing.ingestion.builder import EditionReader, InputGroup


def _reader(
    dataset: str, edition: str | None, *assets: dg.AssetsDefinition
) -> EditionReader:
    def build(group: InputGroup) -> tuple[dg.AssetsDefinition, ...]:
        if (group.dataset, group.edition) != (dataset, edition):
            expected = dataset if edition is None else f"{dataset}/{edition}"
            msg = (
                f"{group.key.to_user_string()}: "
                f"{dataset} reader requires input/{expected}"
            )
            raise ValueError(msg)
        return assets

    return EditionReader(build)


READERS = {
    "mesh": _reader("mesh", None, *meshes),
    "metropoli": _reader("metropoli", "2020", load_metropoli_df),
    "enigh": _reader("enigh", "2020", income),
}
