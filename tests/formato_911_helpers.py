import csv
from collections.abc import Sequence
from io import BytesIO, StringIO
from pathlib import Path
from zipfile import ZipFile

import yaml
from openpyxl import Workbook

from tests.sql_helpers import DBT

_models = yaml.safe_load((DBT / "models/education/schema.yml").read_text())["models"]
_columns = next(m["columns"] for m in _models if m["name"] == "sep_formato_911")
FIELDS = tuple(c["name"].upper() for c in _columns)
COUNT_FIELDS = FIELDS[18:154]
DESCRIPTIONS = {name: f"Descripción de {name}" for name in FIELDS}

SOURCES = {
    "I2425": (
        "2024-2025",
        "utf-8-sig",
        "ESTANDAR_BASICA_I2425.csv",
        "Diccionario de Datos I2425.xlsx",
    ),
    "I2526": (
        "2025-2026",
        "cp1252",
        "BÁSICA 2025-2026.csv",
        "DICCIONARIO DE DATOS.xlsx",
    ),
}


def write_archive(
    directory: Path,
    period: str,
    rows: list[dict[str, str]],
    *,
    header: Sequence[str] = FIELDS,
    dictionary: Sequence[tuple[str, str]] = tuple(DESCRIPTIONS.items()),
) -> Path:
    """Write a synthetic school year. Each row overrides uppercase SEP fields."""
    year, encoding, statistics, workbook_name = SOURCES[period]
    folder = f"EB inicio de cursos {year} CSV"
    path = directory / "sep" / f"{folder}.zip"
    path.parent.mkdir(exist_ok=True)
    defaults = {
        "PERIODO": period,
        "CLAVECCT": "01TEST0001",
        "NIVEL": "PRIMARIA",
        "TURNO": "1",
    }
    data = StringIO()
    writer = csv.writer(data)
    writer.writerow(header)
    for row in rows:
        values = defaults | row
        writer.writerow([values.get(field, "") for field in header])

    book = Workbook()
    sheet = book.active
    assert sheet is not None
    sheet.title = "INICIO-22"
    sheet.append(["NOMBRE", "DESCRIPCION"])
    for field in dictionary:
        sheet.append(field)
    buffer = BytesIO()
    book.save(buffer)
    book.close()
    with ZipFile(path, "w") as archive:
        archive.writestr(f"{folder}/{statistics}", data.getvalue().encode(encoding))
        archive.writestr(f"{folder}/{workbook_name}", buffer.getvalue())
    return path
