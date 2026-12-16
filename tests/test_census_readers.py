import csv
import io
from collections.abc import Sequence
from pathlib import Path
from zipfile import ZipFile

import pandas as pd
import pytest

import dagster as dg
from census_processing.defs.assets.census.census_1990 import census_1990
from census_processing.defs.assets.census.census_2010_2020 import (
    census_2010,
    census_2020,
)
from census_processing.readers.census import load_census, read_census_archive
from tests.azure_helpers import FakeAzure, input_assets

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


def archive_names(year: int, state: int) -> tuple[str, str]:
    if year == 2010:
        return (
            f"resageburb_{state:02d}_2010_csv.zip",
            (
                f"resultados_ageb_urbana_{state:02d}_cpv2010/conjunto_de_datos/"
                f"resultados_ageb_urbana_{state:02d}_cpv2010.csv"
            ),
        )
    return (
        f"ageb_mza_urbana_{state:02d}_cpv2020_csv.zip",
        (
            f"ageb_mza_urbana_{state:02d}_cpv2020/conjunto_de_datos/"
            f"conjunto_de_datos_ageb_urbana_{state:02d}_cpv2020.csv"
        ),
    )


def csv_bytes(
    header: Sequence[str] = HEADER,
    rows: Sequence[Sequence[str]] = (ROW,),
    encoding: str = "utf-8",
) -> bytes:
    buffer = io.StringIO(newline="")
    csv.writer(buffer).writerows([header, *rows])
    return buffer.getvalue().encode(encoding)


def write_archive(directory: Path, year: int, data: bytes, state: int = 1) -> str:
    filename, member = archive_names(year, state)
    with ZipFile(directory / filename, "w") as archive:
        archive.writestr("conjunto_de_datos/dictionary.csv", "not the census data")
        archive.writestr(member, data)
    return filename


def test_census_1990_receives_latin1_file(tmp_path: Path) -> None:
    name = "input/1990/ITER_NALTXT90.txt"
    raw = (
        "entidad\tnom_ent\tmun\tnom_mun\tloc\tnom_loc\tlongitud\tlatitud\taltitud\tpobtot\n"
        '1\tMéxico\t2\tMunicipio\t3\t"Z"\t" CRUZ"\t0\t0\t0\t42\n'
    ).encode("latin1")
    source = input_assets(tmp_path, "census/1990")["input/1990/census"]
    assert source.group_names_by_key[source.key] == "input/1990"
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
    alternate = tmp_path / "renamed.tsv"
    alternate.write_bytes(raw)
    parsed = census_1990(alternate)
    assert isinstance(parsed, pd.DataFrame)
    pd.testing.assert_frame_equal(parsed, frame)
    with pytest.raises(FileNotFoundError):
        census_1990(tmp_path / "absent.tsv")


@pytest.mark.parametrize(("year", "reader"), [(2010, census_2010), (2020, census_2020)])
def test_census_ingest_receives_state_archives(
    tmp_path: Path, year: int, reader: dg.AssetsDefinition
) -> None:
    prefix = f"input/{year}/census/"
    names = [
        write_archive(
            tmp_path, year, csv_bytes(rows=[(f"{state:02d}", "State", *ROW[2:])]), state
        )
        for state in range(1, 33)
    ]
    blobs = {prefix + name: (tmp_path / name).read_bytes() for name in names}
    source = input_assets(tmp_path, f"census/{year}")[f"input/{year}/demography"]
    assert source.group_names_by_key[source.key] == f"input/{year}"
    result = dg.materialize(
        [source, reader],
        resources={
            "azure_blob_storage": FakeAzure(blobs),
            "postgres_manager": dg.mem_io_manager,
        },
    )
    directory = result.output_for_node(source.op.name)
    assert directory == tmp_path / "data" / prefix
    assert {path.name for path in directory.iterdir()} == set(names)
    frame = result.output_for_node(reader.op.name)
    assert frame["_source_file"].tolist() == names
    assert frame["entidad"].tolist() == [f"{state:02d}" for state in range(1, 33)]


@pytest.mark.parametrize("year", [2010, 2020])
def test_missing_census_member_fails(tmp_path: Path, year: int) -> None:
    filename, member = archive_names(year, 1)
    with ZipFile(tmp_path / filename, "w") as archive:
        archive.writestr("other.csv", csv_bytes())
    with pytest.raises(KeyError, match=member):
        load_census(tmp_path, year)


@pytest.mark.parametrize(
    ("year", "state", "encoding"),
    [(2010, 1, "utf-8-sig"), (2020, 1, "utf-8"), (2020, 14, "latin1")],
)
def test_reader_preserves_source_values(
    tmp_path: Path, year: int, state: int, encoding: str
) -> None:
    markers = ("*", "N/D", "N/A", "0", "42")
    rows = [(f"{state:02d}", *ROW[1:8], marker, ROW[9]) for marker in markers]
    filename = write_archive(
        tmp_path, year, csv_bytes(rows=rows, encoding=encoding), state
    )

    result = read_census_archive(tmp_path, year, state)

    assert result.columns.tolist() == [name.lower() for name in HEADER] + [
        "_source_file"
    ]
    assert result["pobtot"].tolist() == list(markers)
    assert result["graproes"].tolist() == ["8.50"] * len(markers)
    assert result["nom_ent"].tolist() == ["México"] * len(markers)
    for column, value in {
        "entidad": f"{state:02d}",
        "mun": "001",
        "loc": "0001",
        "ageb": "001A",
        "mza": "000",
    }.items():
        assert result[column].tolist() == [value] * len(markers)
    assert result["_source_file"].tolist() == [filename] * len(markers)
    assert not result.isna().any().any()


@pytest.mark.parametrize("year", [2010, 2020])
def test_loads_every_state_and_preserves_repeated_records(
    tmp_path: Path, year: int
) -> None:
    filenames = [
        write_archive(
            tmp_path,
            year,
            csv_bytes(
                rows=[ROW, ROW],
                encoding="latin1" if (year, state) == (2020, 14) else "utf-8",
            ),
            state,
        )
        for state in range(1, 33)
    ]
    result = load_census(tmp_path, year)
    assert len(result) == 64
    assert result.index.tolist() == list(range(64))
    assert result["_source_file"].tolist() == [
        filename for filename in filenames for _ in range(2)
    ]
    assert result["ageb"].tolist() == ["001A"] * 64
    assert result["nom_ent"].tolist() == ["México"] * 64
    assert all(
        isinstance(result[column].dtype, pd.StringDtype)
        for column in result.columns
        if column != "_source_file"
    )
