import csv
import io
from collections.abc import Sequence
from pathlib import Path
from zipfile import ZipFile

import pandas as pd
import pytest

import dagster as dg
from census_processing.defs.assets.census.census_1990 import census_1990
from census_processing.ingestion.builder import build_assets
from census_processing.ingestion.census import READERS as CENSUS_READERS
from census_processing.ingestion.historical import READERS
from census_processing.input_manifest import DEFAULT_MANIFEST, load_manifest
from census_processing.readers.census import load_census, read_census_archive
from tests.azure_helpers import FakeAzure

HEADER = (
    "ENTIDAD",
    "NOM_ENT",
    "MUN",
    "NOM_MUN",
    "LOC",
    "NOM_LOC",
    "AGEB",
    "MZA",
    "POBTOT",
    "GRAPROES",
)
ROW = (
    "01",
    "México",
    "001",
    "Municipio",
    "0001",
    "Localidad",
    "001A",
    "000",
    "*",
    "8.50",
)


def census_member(year: int, state: str) -> str:
    if year == 2010:
        return (
            f"resultados_ageb_urbana_{state}_cpv2010/conjunto_de_datos/"
            f"resultados_ageb_urbana_{state}_cpv2010.csv"
        )
    return (
        f"ageb_mza_urbana_{state}_cpv2020/conjunto_de_datos/"
        f"conjunto_de_datos_ageb_urbana_{state}_cpv2020.csv"
    )


def csv_bytes(
    header: Sequence[str] = HEADER,
    rows: Sequence[Sequence[str]] = (ROW,),
    encoding: str = "utf-8",
) -> bytes:
    buffer = io.StringIO(newline="")
    csv.writer(buffer).writerows([header, *rows])
    return buffer.getvalue().encode(encoding)


def archive_bytes(year: int, state: str, data: bytes) -> bytes:
    buffer = io.BytesIO()
    with ZipFile(buffer, "w") as archive:
        archive.writestr("conjunto_de_datos/dictionary.csv", "not the census data")
        archive.writestr(census_member(year, state), data)
    return buffer.getvalue()


def test_census_1990_receives_latin1_file(tmp_path: Path) -> None:
    name = "input/1990/ITER_NALTXT90.txt"
    raw = (
        "entidad\tnom_ent\tmun\tnom_mun\tloc\tnom_loc\tlongitud\tlatitud\taltitud\tpobtot\n"
        '1\tMéxico\t2\tMunicipio\t3\t"Z"\t" CRUZ"\t0\t0\t0\t42\n'
    ).encode("latin1")
    files = [file for file in load_manifest() if file.reader == "census_1990"]
    source, reader = build_assets(files, READERS, project_root=tmp_path)
    assert reader is census_1990
    assert source.key.path == ["input", "census", "1990"]
    assert source.group_names_by_key[source.key] == "input/census"
    assert census_1990.keys_by_input_name == {"census_file": source.key}
    assert (
        census_1990.op.input_def_named("census_file").dagster_type.typing_type is Path
    )
    metadata = census_1990.metadata_by_key[census_1990.key]
    assert (metadata["schema"], metadata["table"]) == ("staging", "census_1990")
    result = dg.materialize(
        [source, census_1990],
        resources={
            "azure_blob_storage": FakeAzure({name: raw}),
            "postgres_manager": dg.mem_io_manager,
        },
    )
    path = result.output_for_node(source.op.name)
    assert path == tmp_path / "data" / name
    frame = result.output_for_node(census_1990.op.name)
    assert frame.columns.tolist() == [
        "nom_ent",
        "nom_mun",
        "nom_loc",
        "pobtot",
        "cvegeo",
    ]
    assert frame.iloc[0].tolist() == ["México", "Municipio", "Z CRUZ", 42, "010020003"]
    alternate = tmp_path / "renamed census.tsv"
    alternate.write_bytes(raw)
    parsed = census_1990(alternate)
    assert isinstance(parsed, pd.DataFrame)
    pd.testing.assert_frame_equal(parsed, frame)
    with pytest.raises(FileNotFoundError):
        census_1990(tmp_path / "absent.tsv")


def test_census_editions_ingest_their_own_state_archives(tmp_path: Path) -> None:
    files = [file for file in load_manifest() if file.reader == "census"]
    assets = build_assets(files, CENSUS_READERS, project_root=tmp_path)
    by_key = {asset.key.to_user_string(): asset for asset in assets}
    assert len(assets) == len(by_key) == 2 * (32 + 1 + 1)
    assert not (tmp_path / "data").exists()
    blobs = {}
    for file in files:
        assert file.edition
        assert file.member
        data = csv_bytes(rows=[(file.member, file.edition, *ROW[2:])])
        blobs[file.blob] = archive_bytes(int(file.edition), file.member, data)
    azure = FakeAzure(blobs)
    result = dg.materialize(
        assets,
        resources={
            "azure_blob_storage": azure,
            "io_manager": dg.mem_io_manager,
            "postgres_manager": dg.mem_io_manager,
        },
    )
    assert sorted(azure.downloads) == sorted(blobs)
    for edition in ("2010", "2020"):
        collection = by_key[f"collection/census/{edition}"]
        paths = result.output_for_node(collection.op.name)
        assert list(paths) == [f"{state:02d}" for state in range(1, 33)]
        assert paths == {
            file.member: tmp_path / file.destination
            for file in files
            if file.edition == edition
        }
        assert collection.asset_deps[collection.key] == {
            by_key[f"input/census/{edition}/{state}"].key for state in paths
        }
        reader = by_key[f"ingest/census/{edition}"]
        assert reader.keys_by_input_name == {"paths": collection.key}
        metadata = reader.metadata_by_key[reader.key]
        assert (metadata["schema"], metadata["table"]) == (
            "ingest",
            f"census_{edition}",
        )
        frame = result.output_for_node(reader.op.name)
        assert frame["_source_file"].tolist() == [path.name for path in paths.values()]
        assert frame["entidad"].tolist() == list(paths)
        assert frame["nom_ent"].tolist() == [edition] * 32


def build_census_assets(
    manifest: Path, project_root: Path
) -> list[dg.AssetsDefinition]:
    files = [file for file in load_manifest(manifest) if file.reader == "census"]
    return build_assets(
        files, CENSUS_READERS, project_root=project_root, manifest_path=manifest
    )


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        ('"32",', "", "missing .*32"),
        ('"32",', '"33",', "unexpected .*33"),
        ('"32",', '"31",', "duplicate member '31'"),
        ("census.editions.2010", "census.editions.2030", "census/2030.*2010 or 2020"),
    ],
)
def test_invalid_census_manifest(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    manifest = tmp_path / "inputs.toml"
    manifest.write_text(DEFAULT_MANIFEST.read_text().replace(old, new, 1))
    with pytest.raises(ValueError, match=expected):
        build_census_assets(manifest, tmp_path)


def test_census_revalidates_persisted_paths(tmp_path: Path) -> None:
    assets = build_census_assets(DEFAULT_MANIFEST, tmp_path)
    reader = next(
        asset for asset in assets if asset.key.path == ["ingest", "census", "2020"]
    )
    paths = {f"{state:02d}": tmp_path / f"{state}.zip" for state in range(32)}
    with pytest.raises(ValueError, match=r"missing .*32.*unexpected .*00"):
        reader(paths)


@pytest.mark.parametrize("year", [2010, 2020])
def test_missing_census_member_fails(tmp_path: Path, year: int) -> None:
    path = tmp_path / "state.zip"
    member = census_member(year, "01")
    with ZipFile(path, "w") as archive:
        archive.writestr(Path(member).name, csv_bytes())
    with pytest.raises(KeyError, match=member):
        load_census({"01": path}, year)


@pytest.mark.parametrize(
    ("year", "state", "encoding"),
    [(2010, "14", "utf-8-sig"), (2020, "01", "utf-8"), (2020, "14", "latin1")],
)
def test_reader_preserves_source_values(
    tmp_path: Path, year: int, state: str, encoding: str
) -> None:
    markers = ("*", "N/D", "N/A", "0", "42")
    rows = [(state, *ROW[1:8], marker, ROW[9]) for marker in markers]
    path = tmp_path / "arbitrary name.zip"
    path.write_bytes(
        archive_bytes(year, state, csv_bytes(rows=rows, encoding=encoding))
    )

    result = read_census_archive(path, year, state)

    assert result.columns.tolist() == [name.lower() for name in HEADER] + [
        "_source_file"
    ]
    assert result["pobtot"].tolist() == list(markers)
    assert result["graproes"].tolist() == ["8.50"] * len(markers)
    assert result["nom_ent"].tolist() == ["México"] * len(markers)
    for column, value in {
        "entidad": state,
        "mun": "001",
        "loc": "0001",
        "ageb": "001A",
        "mza": "000",
    }.items():
        assert result[column].tolist() == [value] * len(markers)
    assert result["_source_file"].tolist() == [path.name] * len(markers)
    assert not result.isna().any().any()


@pytest.mark.parametrize("year", [2010, 2020])
def test_loads_every_state_and_preserves_repeated_records(
    tmp_path: Path, year: int
) -> None:
    paths = {f"{i:02d}": tmp_path / f"part {33 - i}.zip" for i in range(32, 0, -1)}
    for state, path in paths.items():
        encoding = "latin1" if (year, state) == (2020, "14") else "utf-8"
        row = (state, *ROW[1:])
        if state == "01":
            data = csv_bytes(HEADER[::-1], [row[::-1], row[::-1]], encoding)
        else:
            data = csv_bytes(rows=[row, row], encoding=encoding)
        path.write_bytes(archive_bytes(year, state, data))
    (tmp_path / "stale.zip").write_bytes(archive_bytes(year, "01", csv_bytes()))
    result = load_census(paths, year)
    assert len(result) == 64
    assert result.index.tolist() == list(range(64))
    assert result["_source_file"].tolist() == [
        path.name for path in paths.values() for _ in range(2)
    ]
    assert result["entidad"].tolist() == [state for state in paths for _ in range(2)]
    assert result["ageb"].tolist() == ["001A"] * 64
    assert result["nom_ent"].tolist() == ["México"] * 64
    assert all(
        isinstance(result[column].dtype, pd.StringDtype)
        for column in result.columns
        if column != "_source_file"
    )
