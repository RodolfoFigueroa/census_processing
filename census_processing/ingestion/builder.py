"""Build acquisition and reader assets from an expanded input manifest."""

import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Literal

from cfc_dagster_utils.components.azure import AzureBlobInputComponent

import dagster as dg
from census_processing import ingestion
from census_processing.input_manifest import DEFAULT_MANIFEST, LOCAL_ROOT, InputFile


def normalize_id(value: str) -> str:
    """Keep original IDs in the manifest, substituting punctuation for Dagster."""
    return re.sub(r"[^A-Za-z0-9_]", "_", value)


def input_key(file: InputFile) -> dg.AssetKey:
    return dg.AssetKey(["input", *map(normalize_id, file.identity)])


@dataclass(frozen=True)
class InputGroup:
    """A single file or the ordered members of one dataset edition."""

    dataset: str
    edition: str | None
    files: tuple[InputFile, ...]

    @property
    def members(self) -> tuple[str, ...]:
        return tuple(f.member for f in self.files if f.member is not None)

    @property
    def key(self) -> dg.AssetKey:
        if not self.members:
            return input_key(self.files[0])
        parts = ["collection", normalize_id(self.dataset)]
        if self.edition is not None:
            parts.append(normalize_id(self.edition))
        return dg.AssetKey(parts)

    def require_states(self) -> None:
        """Validate national coverage independently of the manifest's member set."""
        expected = {f"{state:02}" for state in range(1, 33)}
        actual = set(self.members)
        if actual != expected or len(self.files) != len(expected):
            msg = (
                f"{self.key.to_user_string()}: expected states 01 through 32 "
                f"once each, missing {sorted(expected - actual)}, "
                f"unexpected {sorted(actual - expected)}"
            )
            raise ValueError(msg)

    def ordered_paths(self, paths: Mapping[str, Path]) -> dict[str, Path]:
        """Validate a fresh or persisted collection against this declaration."""
        expected = set(self.members)
        if paths.keys() != expected:
            msg = (
                f"{self.key.to_user_string()}: "
                f"missing {sorted(expected - paths.keys())}, "
                f"unexpected {sorted(paths.keys() - expected)}"
            )
            raise ValueError(msg)
        for member, path in paths.items():
            if not path.is_absolute():
                msg = f"{self.key.to_user_string()}/{member}: expected an absolute path"
                raise ValueError(msg)
        return {member: paths[member] for member in self.members}


Shape = Literal["single", "collection"]


@dataclass(frozen=True)
class EditionReader:
    factory: Callable[[InputGroup], Iterable[dg.AssetsDefinition]]
    shape: Shape = "single"


@dataclass(frozen=True)
class DatasetReader:
    factory: Callable[[tuple[InputGroup, ...]], Iterable[dg.AssetsDefinition]]
    shape: Shape = "single"


Reader = EditionReader | DatasetReader


def _local_input(file: InputFile, project_root: Path) -> dg.AssetsDefinition:
    key = input_key(file)
    path = project_root / file.destination

    @dg.asset(
        key=key,
        group_name=f"input/{key.path[1]}",
        kinds={"file"},
        metadata={"destination": file.destination},
    )
    def local_input() -> Path:
        """Pass the existing manifest file directly to downstream readers."""
        if not path.resolve().is_relative_to((project_root / LOCAL_ROOT).resolve()):
            msg = f"{key.to_user_string()}: local file escapes {LOCAL_ROOT}: {path}"
            raise dg.Failure(msg)
        if not path.is_file():
            msg = f"{key.to_user_string()}: expected a local file at {path}"
            raise dg.Failure(msg)
        return path

    return local_input


def _azure_input(
    file: InputFile, context: dg.ComponentLoadContext
) -> dg.AssetsDefinition:
    key = input_key(file)
    component = AzureBlobInputComponent(
        key=key, container=file.container, blob=file.blob, destination=file.destination
    )
    (asset,) = component.build_defs(context).assets or []
    if not isinstance(asset, dg.AssetsDefinition):
        msg = f"Azure component did not produce an asset for {file.identity}"
        raise TypeError(msg)
    return asset.with_attributes(group_names_by_key={key: f"input/{key.path[1]}"})


def _acquisition_factory(
    backend: str, project_root: Path
) -> Callable[[InputFile], dg.AssetsDefinition]:
    if backend == "local":
        return partial(_local_input, project_root=project_root.absolute())
    if backend == "azure":
        tree = dg.ComponentTree.from_module(ingestion, project_root=project_root)
        return partial(_azure_input, context=tree.load_context)
    msg = "INPUT_BACKEND must be 'azure' or 'local'"
    raise ValueError(msg)


def _collection(group: InputGroup) -> dg.AssetsDefinition:
    names = {f"member_{normalize_id(member)}": member for member in group.members}

    @dg.asset(
        key=group.key,
        ins={
            name: dg.AssetIn(key=input_key(file))
            for name, file in zip(names, group.files, strict=True)
        },
        group_name=f"collection/{group.key.path[1]}",
    )
    def collection(**inputs: Path) -> dict[str, Path]:
        if unexpected := inputs.keys() - names.keys():
            msg = (
                f"{group.key.to_user_string()}: unexpected inputs {sorted(unexpected)}"
            )
            raise ValueError(msg)
        return group.ordered_paths({names[name]: path for name, path in inputs.items()})

    return collection


def _groups(files: Iterable[InputFile]) -> list[InputGroup]:
    editions: dict[tuple[str, str | None], list[InputFile]] = defaultdict(list)
    for file in files:
        editions[file.dataset, file.edition].append(file)
    return [
        InputGroup(dataset, edition, tuple(items))
        for (dataset, edition), items in editions.items()
    ]


def _ingest(
    groups: list[InputGroup], readers: Mapping[str, Reader]
) -> Iterable[tuple[str, Iterable[dg.AssetsDefinition]]]:
    combined: dict[tuple[str, str], list[InputGroup]] = defaultdict(list)
    for group in groups:
        name = group.files[0].reader
        if name is None:
            continue
        reader = readers.get(name)
        label = f"{group.key.to_user_string()} (reader {name!r})"
        if reader is None:
            msg = f"{label}: unknown reader, expected one of {sorted(readers)}"
            raise ValueError(msg)
        shape = "collection" if group.members else "single"
        if reader.shape != shape:
            msg = f"{label}: expected {reader.shape}, got {shape}"
            raise ValueError(msg)
        if isinstance(reader, EditionReader):
            yield label, reader.factory(group)
        else:
            combined[group.dataset, name].append(group)
    for (dataset, name), editions in combined.items():
        reader = readers[name]
        if isinstance(reader, DatasetReader):
            yield f"{dataset} (reader {name!r})", reader.factory(tuple(editions))


def _reserve_op_name(
    asset: dg.AssetsDefinition, label: str, owners: dict[str, str]
) -> None:
    """Dagster joins key segments with "__", which can also occur inside an ID."""
    if not asset.is_executable:
        return
    name = asset.node_def.name
    if name in owners:
        msg = f"duplicate op name {name}: {owners[name]} and {label}"
        raise ValueError(msg)
    owners[name] = label


def _validate_storage_keys(owners: Mapping[dg.AssetKey, str]) -> None:
    """The filesystem IO manager cannot use one path as both file and directory."""
    for key, label in owners.items():
        for depth in range(1, len(key.path)):
            parent = dg.AssetKey(key.path[:depth])
            if parent in owners:
                msg = (
                    f"overlapping storage keys: {parent.to_user_string()} "
                    f"({owners[parent]}) is a prefix of {key.to_user_string()} "
                    f"({label})"
                )
                raise ValueError(msg)


def _validate_dependencies(
    assets: list[dg.AssetsDefinition], owners: dict[dg.AssetKey, str]
) -> None:
    for asset in assets:
        for name, key in asset.keys_by_input_name.items():
            if key in owners:
                continue
            # dbt lineage edges are resolved separately at production registration.
            if key.path[0] not in {"input", "collection"} and (
                asset.node_def.input_def_named(name).dagster_type.is_nothing
            ):
                continue
            msg = (
                f"{owners[next(iter(asset.keys))]}: unresolved required input "
                f"{name!r} ({key.to_user_string()})"
            )
            raise ValueError(msg)


def build_assets(
    files: Iterable[InputFile],
    readers: Mapping[str, Reader],
    *,
    project_root: Path,
    manifest_path: Path = DEFAULT_MANIFEST,
    backend: str = "azure",
) -> list[dg.AssetsDefinition]:
    """Build a whole manifest or a selected slice, without loading production defs."""
    acquire = _acquisition_factory(backend, project_root)
    assets: list[dg.AssetsDefinition] = []
    owners: dict[dg.AssetKey, str] = {}
    op_owners: dict[str, str] = {}

    def register(asset: dg.AssetsDefinition, label: str) -> None:
        for key in asset.keys:
            if key in owners:
                msg = f"duplicate key {key.to_user_string()}: {owners[key]} and {label}"
                raise ValueError(msg)
            owners[key] = label
        _reserve_op_name(asset, label, op_owners)
        assets.append(asset)

    try:
        groups = _groups(files)
        for group in groups:
            for file in group.files:
                register(acquire(file), "/".join(file.identity))
            if group.members:
                register(_collection(group), "/".join(group.files[0].identity[:-1]))
        _validate_storage_keys(owners)
        for label, outputs in _ingest(groups, readers):
            for asset in outputs:
                register(asset, label)
        _validate_dependencies(assets, owners)
    except ValueError as exc:
        msg = f"{manifest_path}: {exc}"
        raise ValueError(msg) from exc
    return assets
