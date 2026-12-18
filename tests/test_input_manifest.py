import tomllib
import traceback
from pathlib import Path

import pytest

from census_processing.input_manifest import DEFAULT_MANIFEST, load_manifest

_STORAGE = """
[storage]
container = "census-processing"
blob_root = "input"
local_root = "data/input"
"""


def _write(root: Path, declarations: str) -> Path:
    manifest = root / "inputs.toml"
    manifest.write_text(_STORAGE + declarations)
    return manifest


def test_expansion_and_defaults(tmp_path: Path) -> None:
    manifest = _write(
        tmp_path,
        """
[member_sets]
sectors = ["31-33", "01"]

[datasets.unversioned]
file = "a file.txt"
source_artifact = "source.zip"

[datasets.places]
directory = "maps"
files = { "01.1.01" = "west.gpkg" }

[datasets.survey]
provider = "default"
source_url = "https://example.org/"
reader = "custom"

[datasets.survey.editions.2020]
file = "2020/survey.zip"

[datasets.survey.editions.2021]
provider = "new"
source_url = "unknown"
reader = "replacement"
directory = "2021/survey"
members = "sectors"
filename = "archive_{member}.zip"

[datasets.survey.editions.2022]
active = false
source_artifact = "unused.zip"
""",
    )
    files = load_manifest(manifest)
    assert [item.identity for item in files] == [
        ("unversioned",),
        ("places", "01.1.01"),
        ("survey", "2020"),
        ("survey", "2021", "31-33"),
        ("survey", "2021", "01"),
    ]
    assert [item.relative_path for item in files] == [
        "a file.txt",
        "maps/west.gpkg",
        "2020/survey.zip",
        "2021/survey/archive_31-33.zip",
        "2021/survey/archive_01.zip",
    ]
    assert files[0].reader is None
    assert files[0].source_artifact == "source.zip"
    assert files[1].edition is None
    assert files[1].member == "01.1.01"
    assert files[2].member is None
    assert files[2].source_artifact == "survey.zip"
    assert files[2].provider == "default"
    assert files[2].source_url == "https://example.org/"
    assert files[2].reader == "custom"
    assert files[3].provider == "new"
    assert files[3].source_url == "unknown"
    assert files[3].reader == "replacement"
    for item in files:
        assert item.container == "census-processing"
        assert item.blob == f"input/{item.relative_path}"
        assert item.destination == f"data/input/{item.relative_path}"


def test_inventory_is_independent_of_local_files(tmp_path: Path) -> None:
    manifest = tmp_path / "config/inputs.toml"
    manifest.parent.mkdir()
    manifest.write_bytes(DEFAULT_MANIFEST.read_bytes())
    files = load_manifest(manifest)
    assert files == load_manifest()
    assert not (tmp_path / "data").exists()
    for name in (files[0].destination, "data/input/2020/census/stale.zip"):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
    assert load_manifest(manifest) == files


def test_provenance_and_inactive_editions() -> None:
    files = {item.identity: item for item in load_manifest()}
    census = files["census", "1990"]
    assert census.relative_path == "1990/ITER_NALTXT90.txt"
    assert census.source_artifact == "00_nacional_1990_iter_txt.zip"
    assert files["enigh", "2018"].reader is None
    assert files["enigh", "2022"].reader is None
    assert files["enigh", "2020"].reader == "enigh"
    assert files["imip", "primaria"].source_url.endswith("/Primarias.zip")
    assert files["imip", "secundaria"].source_url.endswith("/Secundarias.zip")
    assert {item.source_url for item in files.values() if item.dataset == "denue"} == {
        "https://www.inegi.org.mx/app/descarga/default.html"
    }
    for key in [
        ("conapo",),
        ("scince", "1990"),
        ("scince", "2000"),
        ("geometry_ageb", "1990"),
        ("geometry_mun", "1990"),
        ("historical_centroids", "01.1.01"),
    ]:
        assert files[key].source_url == "unknown"
    with DEFAULT_MANIFEST.open("rb") as stream:
        datasets = tomllib.load(stream)["datasets"]
    for dataset, edition, name in [
        ("census", "2000", "cgpv2000_iter_00_csv.zip"),
        ("ine", "2024", "PRESIDENCIA_2024.zip"),
    ]:
        record = datasets[dataset]["editions"][edition]
        assert record["active"] is False
        assert record["source_artifact"] == name
        assert record["source_url"].startswith("https://")
        assert (dataset, edition) not in files


@pytest.mark.parametrize(
    ("declaration", "field"),
    [
        ('[datasets.a]\nfile="x"\ncredential="private"', "credential"),
        ('[datasets.a]\nfile="x"\ndestination="y"', "destination"),
        ('[datasets.a]\nfile="x"\nblob="y"', "blob"),
        ('[datasets.a]\nfile="x"\nsource_url=false', "source_url"),
        ('[datasets.a]\nfile="x"\nreader=""', "reader"),
        ('[datasets.a]\nfile="x"\nactive=1', "active"),
        ("[datasets.a]\nactive=false", "source_artifact"),
        ('[datasets.a]\nfile="x"\n[datasets.a.editions.20]\nfile="y"', "file"),
        ('[datasets.a]\nfile=""', "file"),
        ('[datasets.a]\ndirectory="a"', "members"),
        ('[datasets.a]\nfile="x"\nmembers="codes"', "members"),
        ('[datasets.a]\ndirectory="x"\nfiles={}', "files"),
        ('[datasets.a]\ndirectory="x"\nfiles={a="../escape"}', "files.a"),
        ('[datasets.a]\ndirectory="x"\nfiles={a="sub/name"}', "files.a"),
        (
            '[datasets.a]\ndirectory="x"\nfiles={a="x"}\nsource_urls={b="y"}',
            "source_urls",
        ),
        (
            '[datasets.a]\nactive=false\ndirectory="x"\nfiles={a="x"}\nsource_urls={a=false}',
            "source_urls.a",
        ),
        ('[datasets.a]\ndirectory="x"\nmembers="bad"\nfilename="{member}"', "bad"),
        ('[member_sets]\nids = ["01", "01"]', "duplicate member"),
        ("[member_sets]\nids = [1]", "member_sets.ids"),
        ("[member_sets]\nids = []", "member_sets.ids"),
        ('[member_sets]\nids = ["../escape"]', "member_sets.ids"),
        ('[datasets.a]\nfile="https://example.org/a?sig=private"', "file"),
        (
            '[datasets.a]\nfile="x"\nsource_url="https://user:private@example.org/"',
            "source_url",
        ),
    ],
)
def test_reject_invalid_declarations(
    tmp_path: Path, declaration: str, field: str
) -> None:
    manifest = _write(tmp_path, declaration)
    with pytest.raises(ValueError, match=r"inputs\.toml") as exc:
        load_manifest(manifest)
    assert field in str(exc.value)
    assert "private" not in str(exc.value)


@pytest.mark.parametrize(
    "declaration",
    [
        '[datasets."sig=private"]\nfile="x"',
        '[datasets."sig=private"]\nfile="x"\n[datasets."sig=private"]',
        '[datasets.a.editions."sig=private"]\nfile="x"',
        '[member_sets]\n"sig=private"=["a"]',
        '[datasets.a]\nfile="x"\n"sig=private"="other"',
        '"sig=private"="other"\n[datasets.a]\nfile="x"',
        (
            '[datasets.a]\ndirectory="x"\nfiles={"sig=private"="a"}\n'
            'source_urls={"sig=private"=false}'
        ),
        '[datasets.a]\nfile="x"\nsource_url="https://example.org/?api_key=private"',
        '[datasets.a]\nfile="x"\nsource_url="https://example.org/?id=1&API-Key=private"',
        '[datasets.a]\nfile="x"\nsource_url="https://example.org/?client_secret=private"',
    ],
)
def test_credentials_are_never_reported(tmp_path: Path, declaration: str) -> None:
    manifest = _write(tmp_path, declaration)
    with pytest.raises(ValueError, match="credentials") as exc:
        load_manifest(manifest)
    assert "private" not in "".join(traceback.format_exception(exc.value))


@pytest.mark.parametrize(
    "name",
    [
        "/absolute",
        "a//b",
        "a/../b",
        "./b",
        "a/",
        "C:/x",
        "a/C:x",
        r"a\b",
        ".cfc-dagster-utils/azure/cache",
        "*.zip",
    ],
)
def test_reject_unsafe_paths(tmp_path: Path, name: str) -> None:
    manifest = _write(tmp_path, f"[datasets.a]\nfile='{name}'")
    with pytest.raises(ValueError, match=r"datasets\.a\.file") as exc:
        load_manifest(manifest)
    assert repr(name) in str(exc.value)


@pytest.mark.parametrize(
    "template",
    [
        "none",
        "{member!s}",
        "{member:02}",
        "{member.x}",
        "{member}{other}",
        "{{member}}",
    ],
)
def test_reject_invalid_templates(tmp_path: Path, template: str) -> None:
    manifest = _write(
        tmp_path,
        f"""
[member_sets]
ids = ["01"]
[datasets.a]
directory = "a"
members = "ids"
filename = "{template}"
""",
    )
    with pytest.raises(ValueError, match=r"datasets\.a\.filename"):
        load_manifest(manifest)


@pytest.mark.parametrize("second", ["root", "root/sub"])
def test_collisions_identify_both_inputs(tmp_path: Path, second: str) -> None:
    manifest = _write(
        tmp_path,
        f"""
[datasets.first]
file = "{second}"
[datasets.unrelated]
file = "root.txt"
[datasets.second.editions.01]
file = "root"
""",
    )
    with pytest.raises(ValueError, match=r"duplicate blob|overlapping paths") as exc:
        load_manifest(manifest)
    assert "first" in str(exc.value)
    assert "second" in str(exc.value)
    assert "01" in str(exc.value)
    assert second in str(exc.value)


@pytest.mark.parametrize(
    ("original", "replacement", "field"),
    [
        ('container = "census-processing"', "", "container"),
        (
            'local_root = "data/input"',
            'local_root = ".cfc-dagster-utils/azure"',
            "local_root",
        ),
        ('blob_root = "input"', 'blob_root = "../other"', "blob_root"),
        ("[storage]", '[storage]\naccount_url = "private"', "account_url"),
    ],
)
def test_reject_storage_overrides(
    tmp_path: Path,
    original: str,
    replacement: str,
    field: str,
) -> None:
    manifest = tmp_path / "invalid.toml"
    manifest.write_text(
        _STORAGE.replace(original, replacement) + '[datasets.a]\nfile="a"'
    )
    with pytest.raises(ValueError, match="storage") as exc:
        load_manifest(manifest)
    assert field in str(exc.value)
    assert "private" not in str(exc.value)
