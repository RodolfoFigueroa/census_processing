from collections import Counter
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import pandas as pd
import pyarrow as pa
import pyarrow.csv as arrow_csv
from openpyxl import load_workbook

KEY = ["periodo", "clavecct", "nivel", "turno"]


@dataclass(frozen=True)
class Edition:
    year: str
    period: str
    encoding: str
    statistics: str
    dictionary: str

    @property
    def archive(self) -> str:
        return f"EB inicio de cursos {self.year} CSV.zip"


EDITIONS = (
    Edition(
        "2024-2025",
        "I2425",
        "utf-8-sig",
        "ESTANDAR_BASICA_I2425.csv",
        "Diccionario de Datos I2425.xlsx",
    ),
    Edition(
        "2025-2026",
        "I2526",
        "cp1252",
        "BÁSICA 2025-2026.csv",
        "DICCIONARIO DE DATOS.xlsx",
    ),
)


def _member(archive: ZipFile, expected: str) -> str:
    suffix = Path(expected).suffix
    members = [n for n in archive.namelist() if n.lower().endswith(suffix)]
    if len(members) != 1 or Path(members[0]).name != expected:
        msg = f"{archive.filename}: expected exactly one {expected}, found {members}"
        raise ValueError(msg)
    return members[0]


def _check_fields(names: list[str], expected: dict[str, str], source: str) -> None:
    counts = Counter(name.lower() for name in names)
    duplicates = [name for name, count in counts.items() if count > 1]
    missing = sorted(expected.keys() - set(names))
    unexpected = sorted(set(names) - expected.keys())
    if missing or unexpected or duplicates:
        msg = (
            f"{source}: missing {missing}, unexpected {unexpected}, "
            f"duplicate or colliding lowercase names {duplicates}"
        )
        raise ValueError(msg)


def _dictionary(archive: ZipFile, name: str) -> dict[str, str]:
    workbook = load_workbook(BytesIO(archive.read(name)), read_only=True)
    try:
        if len(workbook.worksheets) != 1:
            msg = f"{name}: expected exactly one dictionary worksheet"
            raise ValueError(msg)
        rows = list(workbook.worksheets[0].values)
    finally:
        workbook.close()
    if not rows or rows[0] != ("NOMBRE", "DESCRIPCION"):
        msg = f"{name}: expected dictionary headers NOMBRE, DESCRIPCION"
        raise ValueError(msg)
    fields = {str(field): str(description) for field, description in rows[1:]}
    _check_fields([str(row[0]) for row in rows[1:]], fields, name)
    if len(fields) != 156:
        msg = f"{name}: expected 156 dictionary fields, found {len(fields)}"
        raise ValueError(msg)
    return fields


def _counts(values: pd.Series, source: str) -> pd.Series:
    # Validate distinct raw tokens before casting, even for unbounded digit strings.
    for token in values.unique():
        if not token:
            continue
        if not token.isascii() or not token.isdecimal():
            msg = f"{source}: unknown count token {token!r} in {values.name}"
            raise ValueError(msg)
        digits = token.lstrip("0")
        if len(digits) > 10 or (len(digits) == 10 and digits > "2147483647"):
            msg = f"{source}: count {token!r} in {values.name} outside Int32 range"
            raise ValueError(msg)
    return values.mask(values.eq("")).astype("Int32")


def read_formato_911_archive(path: Path, edition: Edition) -> pd.DataFrame:
    """Read the published records with their dictionary as frame metadata."""
    # The legacy ZIP filename for BÁSICA uses DOS CP850, independent of CSV encoding.
    with ZipFile(path, metadata_encoding="cp850") as archive:
        statistics = _member(archive, edition.statistics)
        fields = _dictionary(archive, _member(archive, edition.dictionary))
        with archive.open(statistics) as stream:
            reader = arrow_csv.open_csv(
                stream,
                read_options=arrow_csv.ReadOptions(encoding=edition.encoding),
                parse_options=arrow_csv.ParseOptions(newlines_in_values=True),
                convert_options=arrow_csv.ConvertOptions(
                    column_types={name: pa.string() for name in fields},
                ),
            )
            _check_fields(reader.schema.names, fields, statistics)
            frame = (
                reader.read_all()
                .select(list(fields))
                .to_pandas(types_mapper=lambda _: pd.StringDtype())
            )

    if frame.empty or not frame["PERIODO"].eq(edition.period).all():
        msg = (
            f"{statistics}: expected PERIODO {edition.period}, "
            f"found {frame['PERIODO'].unique().tolist()}"
        )
        raise ValueError(msg)
    # Use dictionary order even if the statistical CSV has reordered columns.
    counts = frame.columns[18:154]
    if counts[0] != "INSC_T" or counts[-1] != "DOC_TOT":
        msg = f"{edition.dictionary}: expected counts from INSC_T to DOC_TOT"
        raise ValueError(msg)
    for field in counts:
        frame[field] = _counts(frame[field], statistics)
    frame.columns = frame.columns.str.lower()
    conflicts = frame.duplicated(KEY, keep=False)
    if conflicts.any():
        sample = frame.loc[conflicts, KEY].drop_duplicates().head().to_dict("records")
        msg = f"{statistics}: duplicate Formato 911 keys: {sample}"
        raise ValueError(msg)
    frame.attrs["dictionary"] = fields
    return frame


def read_formato_911(directory: Path) -> pd.DataFrame:
    """Combine the two editions only if their embedded dictionaries agree."""
    frames = [read_formato_911_archive(directory / e.archive, e) for e in EDITIONS]
    earlier, later = (frame.attrs["dictionary"] for frame in frames)
    if earlier != later:
        changed = sorted(
            name
            for name in earlier.keys() | later.keys()
            if earlier.get(name) != later.get(name)
        )
        msg = f"Incompatible Formato 911 definitions for {changed}"
        raise ValueError(msg)
    return pd.concat(frames, ignore_index=True)
