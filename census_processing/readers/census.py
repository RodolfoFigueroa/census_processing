from collections.abc import Mapping
from pathlib import Path
from zipfile import ZipFile

import pandas as pd

CENSUS_MEMBERS = {
    2010: (
        "resultados_ageb_urbana_{state}_cpv2010/conjunto_de_datos/"
        "resultados_ageb_urbana_{state}_cpv2010.csv"
    ),
    2020: (
        "ageb_mza_urbana_{state}_cpv2020/conjunto_de_datos/"
        "conjunto_de_datos_ageb_urbana_{state}_cpv2020.csv"
    ),
}


def read_census_archive(path: Path, year: int, state: str) -> pd.DataFrame:
    """Decode one state archive without interpreting its statistical values."""
    member = CENSUS_MEMBERS[year].format(state=state)
    # Jalisco 2020 is the only Latin-1 CSV in the frozen archives.
    encoding = "latin1" if (year, state) == (2020, "14") else "utf-8-sig"
    with ZipFile(path) as archive, archive.open(member) as source:
        frame = pd.read_csv(
            source, encoding=encoding, dtype="string", keep_default_na=False
        )
    return frame.rename(columns=str.lower).assign(_source_file=path.name)


def load_census(paths: Mapping[str, Path], year: int) -> pd.DataFrame:
    """Read states in declared order, aligning attributes by column name."""
    return pd.concat(
        [read_census_archive(path, year, state) for state, path in paths.items()],
        ignore_index=True,
    )
