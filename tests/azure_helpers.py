from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Self
from unittest.mock import Mock

import dagster as dg
from census_processing import defs


def input_assets(tmp_path: Path, component_path: str) -> dict[str, dg.AssetsDefinition]:
    """Load production input YAML with temporary destinations."""
    tree = dg.ComponentTree.from_module(defs, project_root=tmp_path)
    inputs = tree.build_defs_at_path(f"components/{component_path}")
    return {
        asset.key.to_user_string(): asset
        for asset in inputs.assets or []
        if isinstance(asset, dg.AssetsDefinition)
    }


class FakeAzure:
    """In-memory storage resource for the real Azure input component."""

    account_name = "offline"
    url = "https://offline.invalid"

    def __init__(self, blobs: dict[str, bytes], *, truncate: bool = False) -> None:
        self.blobs = blobs
        self.truncate = truncate

    def get_client(self) -> nullcontext[Self]:
        return nullcontext(self)

    def get_container_client(self, container: str) -> Self:
        assert container == "census-processing"
        return self

    def list_blobs(self, name_starts_with: str) -> list[SimpleNamespace]:
        return [
            SimpleNamespace(name=name, size=len(data), etag="v1")
            for name, data in self.blobs.items()
            if name.startswith(name_starts_with)
        ]

    def get_blob_client(self, container: str, blob: str) -> Mock:
        assert container == "census-processing"
        data = self.blobs[blob]
        client = Mock()
        client.get_blob_properties.return_value = SimpleNamespace(
            size=len(data), etag="v1"
        )
        client.download_blob.return_value.chunks.return_value = [
            data[:-1] if self.truncate else data
        ]
        return client
