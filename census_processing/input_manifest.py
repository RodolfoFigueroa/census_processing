"""Expand the versioned input inventory without inspecting any data directories."""

import re
import tomllib
from collections.abc import Iterator
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path, PurePosixPath, PureWindowsPath

DEFAULT_MANIFEST = Path(__file__).resolve().parents[1] / "config" / "inputs.toml"
LOCAL_ROOT = "data/input"

_DEFAULTS = {"provider", "source_url", "reader"}
_FILE_FIELDS = {"file", "directory", "members", "filename", "files"}
_DECLARATION = _DEFAULTS | _FILE_FIELDS | {"active", "source_artifact", "source_urls"}
_STORAGE = {
    "container": "census-processing",
    "blob_root": "input",
    "local_root": LOCAL_ROOT,
}
_CREDENTIALS = re.compile(
    r"://[^/?#]*@|(?:sig|signature|token|password|accountkey|api[-_]?key|"
    r"client[-_]?secret|sharedaccesssignature|[?&]key)\s*=",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class InputFile:
    dataset: str
    edition: str | None
    member: str | None
    reader: str | None
    provider: str
    source_url: str
    source_artifact: str
    relative_path: str
    container: str
    blob: str
    destination: str

    @property
    def identity(self) -> tuple[str, ...]:
        return tuple(
            part
            for part in (self.dataset, self.edition, self.member)
            if part is not None
        )


def _table(value: object, field: str) -> dict[str, object]:
    if not isinstance(value, dict) or not value:
        msg = f"{field} must be a nonempty table"
        raise ValueError(msg)
    return value


def _check_fields(table: dict[str, object], field: str, allowed: set[str]) -> None:
    if unknown := table.keys() - allowed:
        for key in unknown:
            _text(key, field)
        msg = f"{field}: unknown fields {sorted(unknown)}"
        raise ValueError(msg)


def _text(value: object, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        msg = f"{field} must be a nonempty string, got {type(value).__name__}"
        raise ValueError(msg)
    if _CREDENTIALS.search(value):
        msg = f"{field}: credentials are not allowed"
        raise ValueError(msg)
    return value


def _path(value: object, field: str) -> str:
    path = _text(value, field)
    parts = path.split("/")
    if any(c in path for c in "\\\x00{}*?") or any(
        part in {"", ".", "..", ".cfc-dagster-utils"} or PureWindowsPath(part).drive
        for part in parts
    ):
        msg = f"{field}: unsafe or reserved relative path {path!r}"
        raise ValueError(msg)
    return path


def _segment(value: object, field: str) -> str:
    name = _path(value, field)
    if "/" in name:
        msg = f"{field}: expected one name, got {name!r}"
        raise ValueError(msg)
    return name


def _member_sets(raw: object) -> dict[str, list[str]]:
    if not isinstance(raw, dict):
        msg = "member_sets must be a table"
        raise TypeError(msg)
    result = {}
    for name, values in raw.items():
        _segment(name, "member_sets")
        field = f"member_sets.{name}"
        if not isinstance(values, list) or not values:
            msg = f"{field}: expected a nonempty list of member IDs"
            raise ValueError(msg)
        seen: dict[str, int] = {}
        for index, value in enumerate(values):
            member = _segment(value, f"{field}[{index}]")
            if member in seen:
                msg = (
                    f"duplicate member {member!r} at {field}[{seen[member]}] "
                    f"and {field}[{index}]"
                )
                raise ValueError(msg)
            seen[member] = index
        result[name] = list(seen)
    return result


def _paths(
    data: dict[str, object], field: str, sets: dict[str, list[str]]
) -> Iterator[tuple[str | None, str]]:
    fields = data.keys() & _FILE_FIELDS
    if fields == {"file"}:
        yield None, _path(data["file"], f"{field}.file")
        return
    if fields not in ({"directory", "files"}, {"directory", "members", "filename"}):
        msg = (
            f"{field}: expected file, directory + files, or directory + members "
            f"+ filename, got {sorted(fields)}"
        )
        raise ValueError(msg)
    directory = _path(data["directory"], f"{field}.directory")
    if "files" in data:
        for member, name in _table(data["files"], f"{field}.files").items():
            _segment(member, f"{field}.files")
            filename = _segment(name, f"{field}.files.{member}")
            yield member, f"{directory}/{filename}"
        return

    key = _text(data["members"], f"{field}.members")
    if key not in sets:
        msg = f"{field}.members: unknown member set {key!r}"
        raise ValueError(msg)
    template = _text(data["filename"], f"{field}.filename")
    if "{member}" not in template:
        msg = f"{field}.filename: expected literal {{member}} in {template!r}"
        raise ValueError(msg)
    for member in sets[key]:
        name = _segment(template.replace("{member}", member), f"{field}.filename")
        yield member, f"{directory}/{name}"


def _declarations(
    datasets: dict[str, object],
) -> Iterator[tuple[str, str | None, dict[str, object]]]:
    for name, raw in datasets.items():
        _segment(name, "datasets")
        field = f"datasets.{name}"
        data = _table(raw, field)
        if "editions" not in data:
            yield name, None, data
            continue
        _check_fields(data, field, _DEFAULTS | {"editions"})
        defaults = {k: _text(data[k], f"{field}.{k}") for k in _DEFAULTS & data.keys()}
        for edition, record in _table(data["editions"], f"{field}.editions").items():
            _segment(edition, f"{field}.editions")
            yield (
                name,
                edition,
                defaults | _table(record, f"{field}.editions.{edition}"),
            )


def _member_urls(data: dict[str, object], field: str) -> dict[str, str]:
    """Retain the distinct download links of explicitly mapped archives."""
    if "source_urls" not in data:
        return {}
    urls = _table(data["source_urls"], f"{field}.source_urls")
    files = _table(data.get("files"), f"{field}.files")
    if urls.keys() != files.keys():
        msg = f"{field}.source_urls must match the files member IDs"
        raise ValueError(msg)
    for member in urls:
        _segment(member, f"{field}.source_urls")
    return {
        member: _text(url, f"{field}.source_urls.{member}")
        for member, url in urls.items()
    }


def _expand(manifest: dict[str, object]) -> Iterator[InputFile]:
    _check_fields(manifest, "manifest", {"datasets", "storage", "member_sets"})
    storage = _table(manifest.get("storage"), "storage")
    _check_fields(storage, "storage", set(_STORAGE))
    for key, expected in _STORAGE.items():
        if storage.get(key) != expected:
            actual = _text(storage.get(key), f"storage.{key}")
            msg = f"storage.{key} must be {expected!r}, got {actual!r}"
            raise ValueError(msg)

    sets = _member_sets(manifest.get("member_sets", {}))
    datasets = _table(manifest.get("datasets"), "datasets")
    for dataset, edition, data in _declarations(datasets):
        field = f"datasets.{dataset}" + (f".editions.{edition}" if edition else "")
        _check_fields(data, field, _DECLARATION)
        active = data.get("active", True)
        if not isinstance(active, bool):
            msg = f"{field}.active must be a boolean"
            raise TypeError(msg)
        provider = _text(data.get("provider", "unknown"), f"{field}.provider")
        reader = _text(data["reader"], f"{field}.reader") if "reader" in data else None
        source = _text(data.get("source_url", "unknown"), f"{field}.source_url")
        urls = _member_urls(data, field)
        if not active and not data.keys() & _FILE_FIELDS:
            _segment(data.get("source_artifact"), f"{field}.source_artifact")
            continue
        for member, path in _paths(data, field, sets):
            artifact = _segment(
                data.get("source_artifact", PurePosixPath(path).name),
                f"{field}.source_artifact",
            )
            if active:
                yield InputFile(
                    dataset=dataset,
                    edition=edition,
                    member=member,
                    reader=reader,
                    provider=provider,
                    source_url=urls.get(member, source) if member else source,
                    source_artifact=artifact,
                    relative_path=path,
                    container=_STORAGE["container"],
                    blob=f"{storage['blob_root']}/{path}",
                    destination=f"{storage['local_root']}/{path}",
                )


def _check_collisions(files: tuple[InputFile, ...]) -> None:
    identities: dict[tuple[str, ...], str] = {}
    for item in files:
        if item.identity in identities:
            msg = (
                f"duplicate identity {item.identity}: {identities[item.identity]} "
                f"and {item.relative_path}"
            )
            raise ValueError(msg)
        identities[item.identity] = item.relative_path

    # Sorting by path components puts a file immediately before its descendants.
    ordered = sorted(files, key=lambda item: PurePosixPath(item.destination).parts)
    for left, right in pairwise(ordered):
        if PurePosixPath(right.destination).is_relative_to(left.destination):
            reason = (
                "duplicate blob" if left.blob == right.blob else "overlapping paths"
            )
            msg = (
                f"{reason}: {left.identity} ({left.blob}) and "
                f"{right.identity} ({right.blob})"
            )
            raise ValueError(msg)


def load_manifest(path: Path = DEFAULT_MANIFEST) -> tuple[InputFile, ...]:
    """Return active inputs in declaration order, with project-relative destinations."""
    try:
        with path.open("rb") as stream:
            files = tuple(_expand(tomllib.load(stream)))
        _check_collisions(files)
    except (ValueError, TypeError) as exc:
        # tomllib can quote a repeated table name before we validate its keys.
        if not _CREDENTIALS.search(str(exc)):
            msg = f"{path}: {exc}"
            raise ValueError(msg) from exc
    else:
        return files
    msg = f"{path}: credentials are not allowed in the manifest"
    raise ValueError(msg)
