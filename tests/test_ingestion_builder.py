from dataclasses import replace
from pathlib import Path

import pytest

import dagster as dg
from census_processing.ingestion.builder import (
    DatasetReader,
    EditionReader,
    InputGroup,
    build_assets,
)
from census_processing.ingestion.conapo import READERS
from census_processing.input_manifest import InputFile, load_manifest


def _manifest(root: Path, text: str) -> Path:
    path = root / "sample.toml"
    path.write_text(
        """
[storage]
container = "census-processing"
blob_root = "input"
local_root = "data/input"
"""
        + text
    )
    return path


@pytest.fixture
def conapo() -> InputFile:
    return next(file for file in load_manifest() if file.dataset == "conapo")


def test_local_collection_uses_only_declared_paths(tmp_path: Path) -> None:
    manifest = _manifest(
        tmp_path,
        """
[datasets.places]
directory = "geo"
files = { "02.1" = "west side.gpkg", "01.2" = "east.gpkg" }
""",
    )
    root = tmp_path / "project"
    assets = build_assets(
        load_manifest(manifest), {}, project_root=root, backend="local"
    )
    assert not root.exists()
    directory = root / "data/input/geo"
    directory.mkdir(parents=True)
    west = directory / "west side.gpkg"
    east = directory / "east.gpkg"
    west.write_bytes(b"west")
    (directory / "extra.gpkg").touch()
    collection = assets[-1]
    failed = dg.materialize_to_memory(assets, raise_on_error=False)
    assert not failed.success
    assert not failed.asset_materializations_for_node(collection.op.name)
    assert not east.exists()

    east.write_bytes(b"east")
    result = dg.materialize_to_memory(assets)
    paths = result.output_for_node(collection.op.name)
    assert list(paths.items()) == [("02.1", west), ("01.2", east)]
    assert west.read_bytes() == b"west"
    assert east.read_bytes() == b"east"


def test_local_input_rejects_directory_and_escape(
    conapo: InputFile, tmp_path: Path
) -> None:
    assets = build_assets(
        [replace(conapo, reader=None)], {}, project_root=tmp_path, backend="local"
    )
    path = tmp_path / conapo.destination
    path.mkdir(parents=True)
    with pytest.raises(dg.Failure, match=r"input/conapo.*expected a local file"):
        dg.materialize_to_memory(assets)

    path.rmdir()
    outside = tmp_path / "outside.zip"
    outside.touch()
    path.symlink_to(outside)
    with pytest.raises(dg.Failure, match=r"input/conapo.*escapes data/input"):
        dg.materialize_to_memory(assets)


def test_acquisitions_follow_logical_identity(tmp_path: Path) -> None:
    path = _manifest(
        tmp_path,
        """
[datasets.places]
directory = "geo"
files = { "01.1.01" = "a.gpkg" }

[datasets.survey.editions.2020]
file = "old.zip"

[datasets.business.editions.2024_11]
directory = "sectors"
files = { "31-33" = "b.zip" }

[datasets.inactive]
active = false
file = "never.zip"
reader = "unused"
""",
    )
    project = tmp_path / "project"
    project.mkdir()
    for filename in ("old.zip", "new.zip"):
        path.write_text(path.read_text().replace("old.zip", filename))
        assets = build_assets(
            load_manifest(path), {}, project_root=project, manifest_path=path
        )
        assert [a.key.to_user_string() for a in assets if a.key.path[0] == "input"] == [
            "input/places/01_1_01",
            "input/survey/2020",
            "input/business/2024_11/31_33",
        ]
        assert [
            a.key.to_user_string() for a in assets if a.key.path[0] == "collection"
        ] == ["collection/places", "collection/business/2024_11"]
        assert not (project / "data").exists()


def test_require_states_checks_actual_identifiers(conapo: InputFile) -> None:
    files = tuple(replace(conapo, member=f"{state:02}") for state in range(1, 33))
    group = InputGroup(conapo.dataset, None, files)
    group.require_states()
    for invalid in (
        files[:-1],
        (*files[:-1], replace(conapo, member="33")),
        (*files, files[0]),
    ):
        with pytest.raises(ValueError, match="states 01 through 32 once each"):
            replace(group, files=invalid).require_states()


def test_reader_scope_and_overrides(tmp_path: Path) -> None:
    path = _manifest(
        tmp_path,
        """
[datasets.sample]
reader = "combined"

[datasets.sample.editions.2024]
file = "first"

[datasets.sample.editions.2025]
file = "second"
reader = "individual"

[datasets.sample.editions.2026]
file = "third"

[datasets.other]
file = "another"
reader = "individual"

[datasets.acquisition_only]
file = "only"
""",
    )

    def individual(group: InputGroup) -> list[dg.AssetsDefinition]:
        @dg.asset(key=["stage", *group.key.path[1:]], deps=[group.key])
        def staged() -> int:
            return 1

        return [staged]

    def combined(groups: tuple[InputGroup, ...]) -> list[dg.AssetsDefinition]:
        assert [group.edition for group in groups] == ["2024", "2026"]

        @dg.asset(deps=[group.key for group in groups])
        def merged() -> int:
            return 1

        return [merged]

    assets = build_assets(
        load_manifest(path),
        {"combined": DatasetReader(combined), "individual": EditionReader(individual)},
        project_root=tmp_path,
        manifest_path=path,
    )
    assert {asset.key.to_user_string() for asset in assets} == {
        "input/sample/2024",
        "input/sample/2025",
        "input/sample/2026",
        "input/other",
        "input/acquisition_only",
        "stage/sample/2025",
        "stage/other",
        "merged",
    }


def test_shared_component_context_reserves_destinations(
    conapo: InputFile, tmp_path: Path
) -> None:
    other = replace(conapo, dataset="other", destination=conapo.destination + "/x")
    with pytest.raises(ValueError, match="Overlapping Azure destinations"):
        build_assets([conapo, other], READERS, project_root=tmp_path)


def test_member_collision(tmp_path: Path) -> None:
    path = _manifest(
        tmp_path,
        """
[datasets.sectors]
directory = "archives"
files = { "31-33" = "first.zip", "31_33" = "second.zip" }
""",
    )
    with pytest.raises(
        ValueError, match=r"sample.toml.*duplicate key.*sectors/31-33 and sectors/31_33"
    ):
        build_assets(load_manifest(path), {}, project_root=tmp_path, manifest_path=path)


@pytest.mark.parametrize(
    ("dataset", "other", "collision"),
    [
        ("a__b", "a.editions.b", "duplicate op name collection__a__b: a__b and a/b"),
        ("a--b", "a.editions.b", "duplicate op name collection__a__b: a--b and a/b"),
        ("a-b", "a_b", "duplicate key collection/a_b: a-b and a_b"),
    ],
)
def test_collection_collision(
    tmp_path: Path, dataset: str, other: str, collision: str
) -> None:
    path = _manifest(
        tmp_path,
        f"""
[datasets.{dataset}]
directory = "one"
files = {{ z = "z.zip" }}

[datasets.{other}]
directory = "two"
files = {{ w = "w.zip" }}
""",
    )
    with pytest.raises(ValueError, match="duplicate") as exc:
        build_assets(load_manifest(path), {}, project_root=tmp_path, manifest_path=path)
    assert str(exc.value) == f"{path}: {collision}"


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    ("kind", "first", "second"),
    [
        ("input", 'file = "abc"', 'file = "def"'),
        (
            "collection",
            'directory = "abc"\nfiles = { x = "one" }',
            'directory = "def"\nfiles = { y = "two" }',
        ),
    ],
)
def test_normalized_key_prefix_collision(
    tmp_path: Path, kind: str, first: str, second: str, *, reverse: bool
) -> None:
    declarations = [
        f"[datasets.a-b]\n{first}",
        f"[datasets.a_b.editions.2020]\n{second}",
    ]
    if reverse:
        declarations.reverse()
    path = _manifest(tmp_path, "\n".join(declarations))
    with pytest.raises(
        ValueError, match=r"sample.toml.*overlapping storage keys"
    ) as exc:
        build_assets(load_manifest(path), {}, project_root=tmp_path, manifest_path=path)
    assert f"{kind}/a_b (a-b)" in str(exc.value)
    assert f"{kind}/a_b/2020 (a_b/2020)" in str(exc.value)


def test_invalid_reader(conapo: InputFile, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"input/conapo.*typo.*unknown reader"):
        build_assets([replace(conapo, reader="typo")], READERS, project_root=tmp_path)
    with pytest.raises(ValueError, match=r"conapo.*expected single, got collection"):
        build_assets([replace(conapo, member="01")], READERS, project_root=tmp_path)
    with pytest.raises(ValueError, match=r"conapo.*unversioned"):
        build_assets([replace(conapo, edition="new")], READERS, project_root=tmp_path)


def test_duplicate_output_key(conapo: InputFile, tmp_path: Path) -> None:
    @dg.asset
    def staged() -> int:
        return 1

    readers = {"conapo": EditionReader(lambda _: [staged])}
    with pytest.raises(
        ValueError, match=r"duplicate key staged.*input/conapo.*input/b"
    ):
        build_assets(
            [conapo, replace(conapo, dataset="b", destination="data/input/b")],
            readers,
            project_root=tmp_path,
        )


@pytest.mark.parametrize("prefix", ["input", "collection"])
def test_missing_required_input(conapo: InputFile, tmp_path: Path, prefix: str) -> None:
    @dg.asset(deps=[dg.AssetKey([prefix, "missing"])])
    def staged() -> int:
        return 1

    with pytest.raises(ValueError, match=rf"conapo.*unresolved.*{prefix}/missing"):
        build_assets(
            [conapo],
            {"conapo": EditionReader(lambda _: [staged])},
            project_root=tmp_path,
        )


def test_external_lineage_only(conapo: InputFile, tmp_path: Path) -> None:
    @dg.asset(deps=[dg.AssetKey(["geo_unit", "2020"])])
    def derived() -> int:
        return 1

    assets = build_assets(
        [conapo],
        {"conapo": EditionReader(lambda _: [derived])},
        project_root=tmp_path,
    )
    assert derived in assets
