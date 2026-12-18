import hashlib
from contextlib import nullcontext
from types import SimpleNamespace
from typing import Self
from unittest.mock import Mock

from azure.core.exceptions import ResourceNotFoundError


class FakeAzure:
    """In-memory storage resource for the real Azure input component."""

    account_name = "offline"
    url = "https://offline.invalid"

    def __init__(self, blobs: dict[str, bytes]) -> None:
        self.blobs = blobs
        self.md5_overrides: dict[str, bytes | None] = {}
        self.streams: dict[str, bytes] = {}
        self.inspections: list[str] = []
        self.downloads: list[str] = []

    def get_client(self) -> nullcontext[Self]:
        return nullcontext(self)

    def get_blob_client(self, container: str, blob: str) -> Mock:
        assert container == "census-processing"

        def properties() -> SimpleNamespace:
            self.inspections.append(blob)
            if blob not in self.blobs:
                raise ResourceNotFoundError(blob)
            data = self.blobs[blob]
            digest = hashlib.md5(data, usedforsecurity=False).digest()
            return SimpleNamespace(
                size=len(data),
                etag=digest.hex(),
                content_settings=SimpleNamespace(
                    content_md5=self.md5_overrides.get(blob, digest)
                ),
            )

        def download(**_kwargs: object) -> Mock:
            self.downloads.append(blob)
            data = self.streams.get(blob, self.blobs[blob])
            stream = Mock()
            stream.chunks.return_value = [data]
            return stream

        client = Mock()
        client.get_blob_properties.side_effect = properties
        client.download_blob.side_effect = download
        return client
