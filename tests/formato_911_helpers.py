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
# SEP supplies six geographic fields in place of the staged locality key.
FIELDS = (
    "ENTIDAD",
    "N_ENTIDAD",
    "MUNICIPIO",
    "N_MUNICIPI",
    "LOCALIDAD",
    "N_LOCALIDAD",
    *(c["name"].upper() for c in _columns[1:151]),
)
STAGED_FIELDS = ("cve_loc", *(name.lower() for name in FIELDS[6:]))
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


def report(**fields: str | int | None) -> dict[str, str | int | None]:
    # Distinguish every source field, including INSC_T and INS_T.
    base: dict[str, str | int | None] = {
        name: i if name.upper() in COUNT_FIELDS else name.upper()
        for i, name in enumerate(STAGED_FIELDS)
    }
    base.update(
        periodo="I2425",
        clavecct="99TEST0001",
        cve_loc="999990001",
        nivel="PRIMARIA",
        subnivel="PRIMARIA GENERAL",
        control="PÚBLICO",
        subcontrol="FEDERAL",
        turno="1",
        n_turno="MATUTINO",
        aula_aexi=6,
        aula_u_t=6,
        gpos_t=6,
        insc_t=53,
    )
    return base | fields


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
