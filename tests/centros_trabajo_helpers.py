import csv
from collections.abc import Sequence
from pathlib import Path

import yaml

from census_processing.readers.centros_trabajo import RENAMES_2025
from tests.sql_helpers import DBT

_models = yaml.safe_load((DBT / "models/education/schema.yml").read_text())["models"]
_columns = next(m["columns"] for m in _models if m["name"] == "sep_centros_trabajo")
FIELDS = tuple(c["name"] for c in _columns if c["data_type"] == "text")
RAW_FIELDS = (*FIELDS, "cv_administrativa", "c_administrativa", "latitud", "longitud")
# The smaller edition only includes these 38 source fields.
_HEADER_2025 = [
    "CV_CCT",
    "C_NOMBRE",
    "C_TIPO",
    "C_ADMINISTRATIVA",
    "INMUEBLE_C_VIALIDAD_PRINCIPAL",
    "INMUEBLE_N_EXTNUM",
    "INMUEBLE_N_INTNUM",
    "INMUEBLE_C_NOM_ENT",
    "INMUEBLE_C_NOM_MUN",
    "INMUEBLE_C_NOM_LOC",
    "INMUEBLE_C_NOM_AMBITO",
    "INMUEBLE_C_TIPO_ASEN",
    "INMUEBLE_C_NOM_ASEN",
    "INMUEBLE_CV_CODIGO_POSTAL",
    "INMUEBLE_LATITUD",
    "INMUEBLE_LONGITUD",
    "SOSTENIMIENTO_C_CONTROL",
    "SOSTENIMIENTO_C_SUBCONTROL",
    "SOSTENIMIENTO_C_DEPENDENCIAN1",
    "SOSTENIMIENTO_C_DEPENDENCIAN2",
    "SOSTENIMIENTO_C_DEPENDENCIAN3",
    "SOSTENIMIENTO_C_DEPENDENCIAN4",
    "DEPOPERATIVA_C_DEPENDENCIAN1",
    "DEPOPERATIVA_C_DEPENDENCIAN2",
    "DEPOPERATIVA_C_DEPENDENCIAN3",
    "DEPOPERATIVA_C_DEPENDENCIAN4",
    "SUPERVISION_CV_CCT",
    "JEFSEC_CV_CCT",
    "SERREG_CV_CCT",
    "C_TURNO_01",
    "C_TURNO_02",
    "C_TURNO_03",
    "TIPONIVELSUB_C_SERVICION1",
    "TIPONIVELSUB_C_SERVICION2",
    "TIPONIVELSUB_C_SERVICION3",
    "C_SERVICIO_CAM",
    "CARACTERISTCA_C_CARACTERIZAN1",
    "CARACTERISTCA_C_CARACTERIZAN2",
]
HEADERS = {
    2024: {name: name for name in RAW_FIELDS},
    2025: {name: RENAMES_2025.get(name.lower(), name.lower()) for name in _HEADER_2025},
}

FILES = {2024: "Catalogo_SIC_2024.csv", 2025: "CNCT_DA_2025_13112025.csv"}


def write_catalogue(
    directory: Path,
    year: int,
    rows: list[dict[str, str]],
    *,
    header: Sequence[str] | None = None,
) -> Path:
    """Write either SEP edition from overrides using canonical lowercase names."""
    path = directory / "sep" / FILES[year]
    path.parent.mkdir(exist_ok=True)
    fields = HEADERS[year]
    names = list(fields) if header is None else header
    defaults = {"cv_cct": "01TEST0001", "latitud": "19", "longitud": "-99"}
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(names)
        for row in rows:
            values = defaults | row
            writer.writerow([values.get(fields.get(name, name), "") for name in names])
    return path
