from pathlib import Path

from dagster_azure.blob import (
    AzureBlobStorageDefaultCredential,
    AzureBlobStorageResource,
)

import dagster as dg
from census_processing.defs.assets.education.reconciliation.assets import (
    decision_manager,
)
from census_processing.defs.resources import PathResource


@dg.definitions
def defs() -> dg.Definitions:
    root_path = Path(__file__).parent.parent
    main_defs = dg.load_from_defs_folder(project_root=root_path)

    extra_defs = dg.Definitions(
        executor=dg.multiprocess_executor.configured({"max_concurrent": 4}),
        resources={
            "azure_blob_storage": AzureBlobStorageResource(
                account_url=dg.EnvVar("AZURE_STORAGE_ACCOUNT_URL"),
                credential=AzureBlobStorageDefaultCredential(),
            ),
            "decision_manager": decision_manager,
            "path_resource": PathResource(config_path=str(root_path / "config")),
        },
    )
    return dg.Definitions.merge(main_defs, extra_defs)
