import re
import tempfile
import zipfile
from collections.abc import Iterator
from pathlib import Path

import geopandas as gpd
import pandas as pd
from pyogrio.errors import DataSourceError, FeatureError

import dagster as dg
from census_processing.defs.assets.common import concat_geodataframes
from census_processing.ingestion.builder import InputGroup, normalize_id

# Check completeness even if the manifest's shared sector set changes.
_SECTORS = frozenset(
    [
        "11",
        "21",
        "22",
        "23",
        "31-33",
        "43",
        "46111",
        "46112-46311",
        "46321-46531",
        "46591-46911",
        "48-49",
        "51",
        "52",
        "53",
        "54",
        "55",
        "56",
        "61",
        "62",
        "71",
        "72_1",
        "72_2",
        "81_1",
        "81_2",
        "93",
    ]
)


def read_df_fallback(path: Path) -> gpd.GeoDataFrame:
    try:
        return gpd.read_file(path)
    except FeatureError:
        # Fall back to fiona if pyogrio fails, as some files have DBF issues
        return gpd.read_file(path, engine="fiona")


@dg.op(pool="denue_io")
def process_denue_path(path: Path) -> gpd.GeoDataFrame:
    with zipfile.ZipFile(path) as zf, tempfile.TemporaryDirectory() as tmpdir:
        zf.extractall(tmpdir)
        tmp_path = Path(tmpdir)

        try:
            out = read_df_fallback(tmp_path / "conjunto_de_datos")
        except DataSourceError as e:
            # Some files have an extra directory level
            dirs_in_tmp = list(tmp_path.iterdir())
            if len(dirs_in_tmp) == 1 and dirs_in_tmp[0].is_dir():
                out = read_df_fallback(dirs_in_tmp[0] / "conjunto_de_datos")
            else:
                err = f"Could not find 'conjunto_de_datos' in {path}"
                raise DataSourceError(err) from e

        out.columns = out.columns.str.lower()
        return (
            out.drop(columns=["latitud", "longitud", "ageb", "manzana"])
            .assign(
                id=lambda df: df["id"].astype("int32"),
                cve_ent=lambda df: df["cve_ent"].astype("string"),
                cve_mun=lambda df: df["cve_mun"].astype("string"),
                cve_loc=lambda df: df["cve_loc"].astype("string"),
                date_1=lambda df: (
                    pd.to_datetime(
                        df["fecha_alta"], format="%Y-%m", errors="coerce"
                    ).dt.date
                ),
                date_2=lambda df: (
                    pd.to_datetime(
                        df["fecha_alta"], format="%Y %m", errors="coerce"
                    ).dt.date
                ),
                fecha_alta=lambda df: df["date_1"].fillna(df["date_2"]),
                codigo_act=lambda df: df["codigo_act"].astype("int32"),
            )
            .drop(columns=["date_1", "date_2"])
            .to_crs("EPSG:6372")
        )


def denue_factory(group: InputGroup) -> list[dg.AssetsDefinition]:
    label = group.key.to_user_string()
    edition = group.edition
    if (
        group.dataset != "denue"
        or edition is None
        or not re.fullmatch(r"[0-9]{4}_(0[1-9]|1[0-2])", edition)
    ):
        msg = f"{label}: expected denue edition YYYY_MM, got {edition!r}"
        raise ValueError(msg)

    sectors = set(group.members)
    if sectors != _SECTORS or len(group.files) != len(_SECTORS):
        msg = (
            f"{label}: expected each DENUE sector once, "
            f"missing {sorted(_SECTORS - sectors)}, "
            f"unexpected {sorted(sectors - _SECTORS)}"
        )
        raise ValueError(msg)
    for file in group.files:
        if not file.relative_path.lower().endswith(".zip"):
            msg = f"{label}: expected ZIP, got {file.relative_path!r}"
            raise ValueError(msg)

    @dg.op(name=f"get_denue_paths_{edition}", out=dg.DynamicOut(Path))
    def get_denue_paths(paths: dict[str, Path]) -> Iterator[dg.DynamicOutput[Path]]:
        for sector, path in group.ordered_paths(paths).items():
            yield dg.DynamicOutput(path, mapping_key=normalize_id(sector))

    @dg.graph_asset(
        key=["staging", "denue", edition],
        ins={"paths": dg.AssetIn(key=group.key)},
        metadata={"schema": "staging", "table": f"denue_{edition}_prepared"},
        group_name="staging/denue",
    )
    def _asset(paths: dict[str, Path]) -> gpd.GeoDataFrame:
        denue_paths = get_denue_paths(paths)
        return concat_geodataframes(denue_paths.map(process_denue_path).collect())

    return [_asset]
