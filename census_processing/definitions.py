import os
from pathlib import Path

from dagster_azure.blob import (
    AzureBlobStorageDefaultCredential,
    AzureBlobStorageResource,
)

import dagster as dg
from census_processing import defs as components
from census_processing.defs.assets.education.location_corrections import (
    location_corrections_prepared,
)
from census_processing.defs.assets.education.reconciliation.assets import (
    decision_manager,
    sep_location_decisions_prepared,
)
from census_processing.defs.resources import PathResource
from census_processing.ingestion import (
    census,
    centroids,
    conapo,
    denue,
    education,
    geometry,
    historical,
    scince,
    single,
)
from census_processing.ingestion.builder import Reader, build_assets
from census_processing.input_manifest import load_manifest

READERS: dict[str, Reader] = {
    **census.READERS,
    **centroids.READERS,
    **conapo.READERS,
    **denue.READERS,
    **education.READERS,
    **geometry.READERS,
    **historical.READERS,
    **scince.READERS,
    **single.READERS,
}


def _validate_dependencies(definitions: dg.Definitions, manifest: Path) -> None:
    # Dagster can silently turn a missing producer into an external asset.
    specs = [
        spec
        for asset in definitions.assets or []
        if isinstance(asset, dg.AssetsDefinition) and asset.is_materializable
        for spec in asset.specs
    ]
    producers = {spec.key for spec in specs}
    for spec in specs:
        for dep in spec.deps:
            if dep.asset_key not in producers:
                msg = (
                    f"{manifest}: {spec.key.to_user_string()} requires "
                    f"{dep.asset_key.to_user_string()} but no active asset produces it"
                )
                raise ValueError(msg)


@dg.definitions
def defs() -> dg.Definitions:
    root_path = Path(__file__).resolve().parents[1]
    manifest = root_path / "config" / "inputs.toml"
    backend = os.getenv("INPUT_BACKEND", "azure")
    assets = build_assets(
        load_manifest(manifest),
        READERS,
        project_root=root_path,
        manifest_path=manifest,
        backend=backend,
    )
    tree = dg.ComponentTree.from_module(components, project_root=root_path)
    resources = {
        "decision_manager": decision_manager,
        "path_resource": PathResource(config_path=str(root_path / "config")),
    }
    if backend == "azure":
        resources["azure_blob_storage"] = AzureBlobStorageResource(
            account_url=dg.EnvVar("AZURE_STORAGE_ACCOUNT_URL"),
            credential=AzureBlobStorageDefaultCredential(),
        )
    project = dg.Definitions(
        assets=[
            *assets,
            location_corrections_prepared,
            sep_location_decisions_prepared,
        ],
        executor=dg.multiprocess_executor.configured({"max_concurrent": 4}),
        resources=resources,
    )
    definitions = dg.Definitions.merge(
        project, tree.build_defs_at_path("dbt"), tree.build_defs_at_path("postgres")
    )
    _validate_dependencies(definitions, manifest)
    return definitions
