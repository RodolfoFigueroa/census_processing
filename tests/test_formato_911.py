from pathlib import Path
from zipfile import ZipFile

import pandas as pd
import pytest
import yaml

import dagster as dg
from census_processing.defs.assets.education.formato_911 import sep_formato_911_prepared
from census_processing.readers.formato_911 import (
    EDITIONS,
    KEY,
    Edition,
    read_formato_911_archive,
)
from tests.formato_911_helpers import DESCRIPTIONS, FIELDS, STAGED_FIELDS, write_archive
from tests.sql_helpers import DBT


@pytest.mark.parametrize("edition", EDITIONS)
def test_reordered_fields_preserve_text_and_nullable_counts(
    tmp_path: Path, edition: Edition
) -> None:
    row = {
        "ENTIDAD": "01",
        "MUNICIPIO": "002",
        "LOCALIDAD": "0003",
        "N_LOCALIDAD": "NA",
        "DOMICILIO": '  Peña, "México" \u2013 Nº 1\n2º piso ',
        "C_CARACTERIZAN2": "NO APLICA",
        "TIPO_ORG_ALUMNOS": "NO APLICA EN ESTE NIVEL",
        "INSC_T": "35",
        "INS_T": "36",
        "GPOS_T": "1",
        "AULA_AEXI": "0",
        "AULA_U_T": "0",
        "AULA_A_T": "",
        "DOC_TOT": "2147483647",
    }
    path = write_archive(tmp_path, edition.period, [row], header=FIELDS[::-1])
    frame = read_formato_911_archive(path, edition)
    assert frame.attrs["dictionary"] == DESCRIPTIONS
    assert frame.shape == (1, 156)
    assert frame.columns.tolist() == [name.lower() for name in FIELDS]
    assert (
        frame.dtypes.astype(str).tolist()
        == ["string"] * 18 + ["Int32"] * 136 + ["string"] * 2
    )
    for name, value in row.items():
        actual = frame.loc[0, name.lower()]
        if value == "":
            assert pd.isna(actual)
        elif name in FIELDS[18:154]:
            assert actual == int(value)
        else:
            assert actual == value


@pytest.mark.parametrize("suffix", [".csv", ".xlsx"])
@pytest.mark.parametrize("copies", [0, 2])
def test_requires_one_expected_member(tmp_path: Path, suffix: str, copies: int) -> None:
    path = write_archive(tmp_path, "I2425", [{}])
    with ZipFile(path) as archive:
        contents = {n: archive.read(n) for n in archive.namelist()}
    with ZipFile(path, "w") as archive:
        for name, contents_bytes in contents.items():
            for i in range(copies if name.endswith(suffix) else 1):
                archive.writestr(f"{i}/{name}", contents_bytes)
    with pytest.raises(ValueError, match=rf"expected exactly one.*{suffix}"):
        read_formato_911_archive(path, EDITIONS[0])


@pytest.mark.parametrize(
    ("header", "problem"),
    [
        (FIELDS[1:], "missing.*ENTIDAD"),
        ((*FIELDS, "EXTRA"), "unexpected.*EXTRA"),
        ((*FIELDS, "ENTIDAD"), "duplicate.*entidad"),
        ((*FIELDS, "entidad"), "colliding.*entidad"),
    ],
)
def test_invalid_header(tmp_path: Path, header: tuple[str, ...], problem: str) -> None:
    path = write_archive(tmp_path, "I2425", [{}], header=header)
    with pytest.raises(ValueError, match=problem):
        read_formato_911_archive(path, EDITIONS[0])


@pytest.mark.parametrize("changed", ["name", "description", "duplicate"])
def test_dictionaries_must_agree(tmp_path: Path, changed: str) -> None:
    dictionary = list(DESCRIPTIONS.items())
    if changed == "name":
        dictionary[0] = ("RENAMED", dictionary[0][1])
    elif changed == "description":
        dictionary[0] = ("ENTIDAD", "NUEVO SIGNIFICADO")
    else:
        dictionary.append(dictionary[0])
    earlier = write_archive(tmp_path, "I2425", [{}])
    later = write_archive(tmp_path, "I2526", [{}], dictionary=dictionary)
    with pytest.raises(ValueError, match=r"ENTIDAD|duplicate.*entidad"):
        sep_formato_911_prepared(zip_2025_2026=later, zip_2024_2025=earlier)


@pytest.mark.parametrize(
    "token", ["*", "NA", "NO APLICA", "-1", "1.0", "1e1", "2147483648", "9" * 50]
)
def test_invalid_count(tmp_path: Path, token: str) -> None:
    path = write_archive(tmp_path, "I2425", [{"DOC_TOT": token}])
    with pytest.raises(ValueError, match="DOC_TOT"):
        read_formato_911_archive(path, EDITIONS[0])


def test_classroom_suppression_is_not_missing(tmp_path: Path) -> None:
    path = write_archive(tmp_path, "I2425", [{"AULA_U_T": "*"}])
    with pytest.raises(ValueError, match=r"unknown count token.*AULA_U_T"):
        read_formato_911_archive(path, EDITIONS[0])


@pytest.mark.parametrize("rows", [[], [{}, {"PERIODO": "I2526"}]])
def test_expected_period_required(tmp_path: Path, rows: list[dict[str, str]]) -> None:
    path = write_archive(tmp_path, "I2425", rows)
    with pytest.raises(ValueError, match="PERIODO I2425"):
        read_formato_911_archive(path, EDITIONS[0])


def test_duplicate_key_identifies_conflicting_record(tmp_path: Path) -> None:
    path = write_archive(tmp_path, "I2425", [{}, {"INSC_T": "99"}])
    with pytest.raises(
        ValueError, match=r"duplicate.*I2425.*01TEST0001.*PRIMARIA.*turno"
    ):
        read_formato_911_archive(path, EDITIONS[0])


def test_staging_combines_geographic_fields_into_locality_key(tmp_path: Path) -> None:
    earlier = write_archive(
        tmp_path, "I2425", [{"ENTIDAD": "8", "MUNICIPIO": "37", "LOCALIDAD": "1"}]
    )
    later = write_archive(
        tmp_path, "I2526", [{"ENTIDAD": "01", "MUNICIPIO": "002", "LOCALIDAD": "0643"}]
    )
    reports = sep_formato_911_prepared(zip_2025_2026=later, zip_2024_2025=earlier)
    assert isinstance(reports, pd.DataFrame)
    reordered = sep_formato_911_prepared(zip_2024_2025=earlier, zip_2025_2026=later)
    assert isinstance(reordered, pd.DataFrame)
    pd.testing.assert_frame_equal(reports, reordered)
    assert tuple(reports.columns) == STAGED_FIELDS
    assert reports["cve_loc"].tolist() == ["080370001", "010020643"]


def test_complete_replacement_preserves_all_levels_and_shifts(tmp_path: Path) -> None:
    rows = [
        {"NIVEL": "INICIAL"},
        {"NIVEL": "PREESCOLAR"},
        {"NIVEL": "PREESCOLAR", "TURNO": "2"},
    ]
    earlier = write_archive(tmp_path, "I2425", rows)
    later = write_archive(tmp_path, "I2526", [{"INSC_T": "27"}])
    first = sep_formato_911_prepared(zip_2025_2026=later, zip_2024_2025=earlier)
    assert isinstance(first, pd.DataFrame)
    assert first["nivel"].tolist() == [
        "INICIAL",
        "PREESCOLAR",
        "PREESCOLAR",
        "PRIMARIA",
    ]
    assert first["turno"].tolist() == ["1", "1", "2", "1"]
    assert not first.duplicated(KEY).any()
    earlier = write_archive(tmp_path, "I2425", rows[::-1])
    later = write_archive(tmp_path, "I2526", [{"INSC_T": "28"}])
    second = sep_formato_911_prepared(zip_2025_2026=later, zip_2024_2025=earlier)
    assert isinstance(second, pd.DataFrame)
    assert first.loc[3, "insc_t"] == 27
    first.loc[3, "insc_t"] = 28
    pd.testing.assert_frame_equal(
        first.sort_values(KEY, ignore_index=True),
        second.sort_values(KEY, ignore_index=True),
    )


def test_staging_metadata_and_dependencies() -> None:
    asset = sep_formato_911_prepared
    assert asset.key == dg.AssetKey(["staging", "education", "formato_911"])
    assert asset.keys_by_input_name == {
        f"zip_{year}": dg.AssetKey(["input", "sep", "formato_911", year])
        for year in ("2024_2025", "2025_2026")
    }
    assert asset.get_io_manager_key_for_asset_key(asset.key) == "postgres_manager"
    metadata = asset.metadata_by_key[asset.key]
    assert metadata["table"] == "sep_formato_911_prepared"
    sources = yaml.safe_load((DBT / "models/sources.yml").read_text())["sources"]
    source = next(s for s in sources if s["name"] == "census_staging")
    assert source["schema"] == metadata["schema"] == "staging"
    table = next(t for t in source["tables"] if t["name"] == metadata["table"])
    assert dg.AssetKey(table["config"]["meta"]["dagster"]["asset_key"]) == asset.key
