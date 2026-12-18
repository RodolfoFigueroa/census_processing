import sqlite3
from collections import Counter
from collections.abc import Generator
from contextlib import closing, contextmanager
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch
from zipfile import ZipFile

import geopandas as gpd
import pandas as pd
import psycopg
import psycopg2
import pyogrio
import pytest
import shapely
import sqlalchemy as sa
from cfc_dagster_utils.managers.postgres import PostgresIOManager
from cfc_dagster_utils.resources import PostgresResource
from pyproj import CRS
from shapely.geometry import LineString, MultiLineString, Point, box

from census_processing.ingestion.builder import build_assets
from census_processing.ingestion.geometry import READERS
from census_processing.input_manifest import load_manifest
from census_processing.readers import mg
from tests.mg_sql import COLUMNS, INTEGERS, model_sql, public_columns, sql_type
from tests.sql_helpers import sqlite_database

BLOCK = box(2_500_000, 1_000_000, 2_500_010, 1_000_010)
# Same projection, with the alternative ITRF2008 datum used by the point layer.
ITRF = CRS.from_epsg(6372).to_wkt("WKT1_ESRI").replace("Mexico_ITRF2008", "ITRF_2008")


def observations(state: str, layer: mg.Layer) -> gpd.GeoDataFrame:
    if layer == "fm":
        frame = gpd.GeoDataFrame(
            {
                "CVEFT": pd.Series([3, 1, 2], dtype="Int32"),
                "CVEVIAL": "02528",
                "CVESEG": "00001",
                "NOMVIAL": ["Puerto Madero", "Puerto Madero", "  "],
                "TIPOVIAL": "Calle",
                "CVE_AGEB": "5614" if state == "08" else "561A",
                "CVE_MZA": ["005", "006", "006"],
            },
            geometry=[
                LineString(list(BLOCK.exterior.coords)[:2]),
                MultiLineString([[(0, 0), (1, 1)], [(2, 2), (3, 3)]]),
                LineString(BLOCK.exterior),
            ],
            crs=6372,
        )
        for i, labels in enumerate(
            (
                ["Puerto de Palos", "Puerto Cabello", "Ninguno"],
                ["Puerto Cabello", "Puerto de Palos", "N/S"],
                ["Puerto Arista", "Santa Clara", "N/A"],
            ),
            1,
        ):
            frame[f"CVEVIAL{i}"] = "00003"
            frame[f"CVESEG{i}"] = "00004"
            frame[f"CVEREF{i}"] = pd.Series(
                [None, None, 0], dtype="Int64" if i == 3 else "Int32"
            )
            frame[f"TIPOVR{i}"] = "Vía"
            frame[f"NOMREF{i}"] = labels
    else:
        frame = gpd.GeoDataFrame(
            {
                "CONDICION": ["N/A", "N/S", "Otro", "Otro"],
                "GEOGRAFICO": ["Escuela", "Jardín", "Antena", "Antena"],
                "NOMSERV": ["", "Ninguno", "Jardín", "Jardín"],
                "TIPO": ["Primaria", "Parque", "Equipo", "Equipo"],
                "CVE_SERV": pd.Series([None, 1, 1, 1], dtype="Int32"),
                "AMBITO": ["Urbana", "Rural", "Rural", "Rural"],
                "CVE_AGEB": [None, "561A", "561A", "561A"],
                "CVE_MZA": None,
            },
            geometry=[BLOCK.centroid, Point(2, 3), Point(3, 4), Point(3, 4)],
            crs=6372,
        )
        frame.loc[4] = frame.loc[1]
        frame.loc[4, "CVE_MZA"] = "005"
    frame["CVE_ENT"] = state
    frame["CVE_MUN"] = "037"
    frame["CVE_LOC"] = "0001"
    frame["CVEGEO"] = (
        state + "0370001" + frame["CVE_AGEB"].fillna("") + frame["CVE_MZA"].fillna("")
    )
    return frame


def members(
    directory: Path, state: str, layer: mg.Layer, frame: gpd.GeoDataFrame
) -> dict[str, bytes]:
    folder = f"{state}_fixture"
    stem = f"{state}{layer}"
    path = directory / f"{stem}.shp"
    encoding = "UTF-8" if state == "02" else "ISO-8859-1"
    frame.to_file(path, encoding=encoding)
    if state == "02":
        path.with_suffix(".prj").write_text(ITRF)
    if layer == "sip" and state != "02":
        path.with_suffix(".cpg").write_bytes(b"ISO 88591")
    return {
        f"{folder}/{part.name}": part.read_bytes()
        for part in directory.glob(f"{stem}.*")
    }


def write_state(directory: Path, state: str, contents: dict[str, bytes]) -> Path:
    path = directory / f"{state}_fixture.zip"
    with ZipFile(path, "w") as archive:
        for name, data in contents.items():
            archive.writestr(name, data)
    return path


def check_layout(frame: pd.DataFrame, layer: mg.Layer) -> None:
    assert isinstance(frame, gpd.GeoDataFrame)
    assert frame.columns.tolist() == COLUMNS[layer]
    assert frame.geometry.name == "geometry"
    assert frame.crs == CRS.from_epsg(6372)
    for name in COLUMNS[layer][:-1]:
        dtype = frame[name].dtype
        if name in INTEGERS:
            assert dtype == pd.Int32Dtype()
        else:
            assert dtype == pd.StringDtype(storage="pyarrow")


def test_both_national_layers(tmp_path: Path) -> None:
    states = [f"{i:02d}" for i in range(1, 33)]
    paths = {}
    (tmp_path / "01_extra.zip").write_bytes(b"undeclared")
    for state in states:
        paths[state] = write_state(
            tmp_path,
            state,
            {
                **members(tmp_path, state, "fm", observations(state, "fm")),
                **members(tmp_path, state, "sip", observations(state, "sip")),
                f"{state}_fixture/{state}m.shp": b"unrelated",
                f"__MACOSX/{state}_fixture/{state}fm.shp": b"sidecar",
                f"{state}_fixture/._{state}sip.shp": b"sidecar",
            },
        )
    for layer in ("fm", "sip"):
        with patch.object(pyogrio, "open_arrow", wraps=pyogrio.open_arrow) as opened:
            frames = list(mg.mg_batches(paths, layer).open_batches())
        assert len(frames) == opened.call_count == 32
        for state, frame, call in zip(
            states, frames, opened.call_args_list, strict=True
        ):
            check_layout(frame, layer)
            assert call.kwargs == {
                "batch_size": 32768,
                "use_pyarrow": True,
                "encoding": "UTF-8" if state == "02" else "ISO-8859-1",
            }
            assert frame["cvegeo"].str.startswith(state).all()
            if layer == "sip":
                assert frame["cvegeo"].str.len().tolist() == [9, 13, 13, 13, 16]
                assert frame["cve_mza"].isna().tolist() == [True] * 4 + [False]
                assert frame["cve_ageb"].isna().tolist() == [True] + [False] * 4
                assert frame["geografico"].tolist() == [
                    "Escuela",
                    "Jardín",
                    "Antena",
                    "Antena",
                    "Jardín",
                ]
                assert frame["nomserv"].isna().tolist() == [True] + [False] * 4
                assert frame["condicion"].tolist() == [
                    "N/A",
                    "N/S",
                    "Otro",
                    "Otro",
                    "N/S",
                ]
                assert frame["ambito"].tolist() == ["Urbana"] + ["Rural"] * 4
                assert frame.iloc[1]["cve_serv"] == frame.iloc[2]["cve_serv"] == 1
                assert frame.iloc[1]["geometry"] != frame.iloc[2]["geometry"]
                assert frame.iloc[2].equals(frame.iloc[3])
                assert frame.iloc[0]["geometry"] == BLOCK.centroid
            else:
                assert frame["cve_mza"].tolist() == ["005", "006", "006"]
                assert frame["cvevial"].tolist() == ["02528"] * 3
                assert frame["cveseg"].tolist() == ["00001"] * 3
                assert frame["nomvial"].tolist() == [
                    "Puerto Madero",
                    "Puerto Madero",
                    pd.NA,
                ]
                assert frame["tipovr1"].tolist() == ["Vía"] * 3
                assert frame["cveref3"].tolist() == [pd.NA, pd.NA, 0]
                assert frame[["nomref1", "nomref2", "nomref3"]].to_numpy().tolist() == [
                    ["Puerto de Palos", "Puerto Cabello", "Puerto Arista"],
                    ["Puerto Cabello", "Puerto de Palos", "Santa Clara"],
                    ["Ninguno", "N/S", "N/A"],
                ]
                assert BLOCK.boundary.covers(frame.iloc[0]["geometry"])
                assert len(frame.iloc[1]["geometry"].geoms) == 2
                assert frame.iloc[2]["geometry"].is_closed


@pytest.mark.parametrize(
    "problem",
    [
        "missing",
        "broken",
        "folder",
        "stem",
        "sidecar",
        "mixed",
        "encoding",
        "empty",
    ],
)
def test_inventory_fails_before_reading(tmp_path: Path, problem: str) -> None:
    first = write_state(
        tmp_path, "01", members(tmp_path, "01", "sip", observations("01", "sip"))
    )
    contents = members(tmp_path, "02", "sip", observations("02", "sip"))
    member = "02_fixture/02sip.shx"
    match problem:
        case "missing":
            pass
        case "broken":
            (tmp_path / "02_fixture.zip").write_bytes(b"invalid")
        case _:
            if problem in {"folder", "stem", "sidecar", "mixed", "empty"}:
                replacement = {
                    "folder": "wrong/02sip.shx",
                    "stem": "02_fixture/01sip.shx",
                    "sidecar": "02_fixture/._02sip.shx",
                    "mixed": "extra/02sip.shx",
                    "empty": member,
                }[problem]
                contents[replacement] = contents[member] if problem != "empty" else b""
                if problem not in {"mixed", "empty"}:
                    del contents[member]
            else:
                contents["02_fixture/02sip.cpg"] = b"unsupported"
            write_state(tmp_path, "02", contents)
    paths = {"01": first, "02": tmp_path / "02_fixture.zip"}
    with (
        patch.object(pyogrio, "open_arrow") as opened,
        pytest.raises(ValueError, match=r"State 02 sip") as exc,
    ):
        next(mg.mg_batches(paths, "sip").open_batches())
    opened.assert_not_called()
    assert "fixture" not in str(exc.value)


@pytest.mark.parametrize(
    ("layer", "field", "value", "reason"),
    [
        ("fm", "CVE_ENT", "02", "cve_ent"),
        ("fm", "CVE_MUN", "37", "cve_mun"),
        ("fm", "CVE_LOC", "   ", "cve_loc"),
        ("fm", "CVE_AGEB", None, "cve_ageb"),
        ("fm", "CVE_MZA", "", "cve_mza"),
        ("fm", "CVEFT", None, "cveft"),
        ("fm", "CVEREF3", 2**31, "cveref3"),
        ("sip", "CVE_MZA", "005", "without cve_ageb"),
        ("sip", "CVE_AGEB", "561A", "cvegeo"),
        ("sip", "CVEGEO", "0103700010000", "cvegeo"),
        ("sip", "CVEGEO", "010370001561A005", "cvegeo"),
        ("sip", "CVEGEO", "", "cvegeo"),
        ("sip", "CVE_AGEB", "123", "cve_ageb"),
        ("sip", "CVE_SERV", "12", "type for cve_serv"),
        ("sip", "EXTRA", "unexpected", "layout"),
    ],
)
def test_reject_invalid_attributes(
    tmp_path: Path, layer: mg.Layer, field: str, value: str | int | None, reason: str
) -> None:
    frame = observations("01", layer)
    if field == "CVE_SERV":
        frame[field] = value
    else:
        frame.loc[0, field] = value
    path = write_state(tmp_path, "01", members(tmp_path, "01", layer, frame))
    with pytest.raises(ValueError, match=f"State 01 {layer}: .*{reason}"):
        list(mg.read_mg_state(path, layer, "01"))


@pytest.mark.parametrize(
    ("original", "damaged", "field"),
    [
        ("Vía".encode(), b"V\xffia", "tipovr1"),
        (b" 3", b" x", "cveft"),
    ],
)
def test_bad_dbf_values(
    tmp_path: Path, original: bytes, damaged: bytes, field: str
) -> None:
    contents = members(tmp_path, "02", "fm", observations("02", "fm"))
    name = "02_fixture/02fm.dbf"
    raw = contents[name]
    start = int.from_bytes(raw[8:10], "little")
    contents[name] = raw[:start] + raw[start:].replace(original, damaged, 1)
    path = write_state(tmp_path, "02", contents)
    with pytest.raises(ValueError, match=f"State 02 fm: .*{field}"):
        list(mg.read_mg_state(path, "fm", "02"))


@pytest.mark.parametrize("damage", ["deleted", "count"])
def test_count_checks_after_final_frame(tmp_path: Path, damage: str) -> None:
    contents = members(tmp_path, "01", "fm", observations("01", "fm"))
    dbf = bytearray(contents["01_fixture/01fm.dbf"])
    if damage == "deleted":
        dbf[int.from_bytes(dbf[8:10], "little")] = ord("*")
        expected, actual = 3, 2
    else:
        dbf[4:8] = (4).to_bytes(4, "little")
        expected, actual = 4, 3
    contents["01_fixture/01fm.dbf"] = bytes(dbf)
    path = write_state(tmp_path, "01", contents)
    batches = mg.read_mg_state(path, "fm", "01")
    assert len(next(batches)) == actual
    with pytest.raises(ValueError, match=f"DBF {expected}, SHX 3, read {actual}"):
        next(batches)


@pytest.mark.parametrize(
    "projection",
    [" ", ITRF.replace("2500000.0", "1000000.0"), ITRF.replace("ITRF_2008", "Unknown")],
)
def test_reject_missing_or_unverified_crs(tmp_path: Path, projection: str) -> None:
    contents = members(tmp_path, "02", "fm", observations("02", "fm"))
    contents["02_fixture/02fm.prj"] = projection.encode()
    path = write_state(tmp_path, "02", contents)
    with pytest.raises(ValueError, match=r"State 02 fm: .*CRS"):
        list(mg.read_mg_state(path, "fm", "02"))


@pytest.mark.parametrize(
    ("layer", "geometry"),
    [
        ("fm", None),
        ("fm", LineString()),
        ("fm", LineString([(0, 0), (0, 0)])),
        ("sip", Point(float("inf"), 0)),
        ("sip", Point(1, 2, float("inf"))),
        ("sip", LineString([(0, 0), (1, 1)])),
    ],
)
@pytest.mark.parametrize("step", ["from_wkb", "to_crs"])
def test_validate_before_and_after_transform(
    tmp_path: Path, layer: mg.Layer, geometry: shapely.Geometry | None, step: str
) -> None:
    frame = observations("01", layer)
    path = write_state(tmp_path, "01", members(tmp_path, "01", layer, frame))
    frame["geometry"] = gpd.GeoSeries([geometry] * len(frame), crs=6372)
    owner, result = (
        (gpd.GeoSeries, frame.geometry)
        if step == "from_wkb"
        else (gpd.GeoDataFrame, frame)
    )
    with (
        patch.object(owner, step, return_value=result),
        pytest.raises(ValueError, match=r"State 01 .*geometry"),
    ):
        list(mg.read_mg_state(path, layer, "01"))


def test_cross_batch_duplicate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mg, "_BATCH_SIZE", 2)
    frame = observations("01", "fm")
    frame.loc[2, "CVEFT"] = 1
    path = write_state(tmp_path, "01", members(tmp_path, "01", "fm", frame))
    batches = mg.read_mg_state(path, "fm", "01")
    assert len(next(batches)) == 2
    with pytest.raises(ValueError, match="State 01 fm: Duplicate"):
        next(batches)


class RecordingDatabase:
    def __init__(self) -> None:
        self.blocked = Mock(
            side_effect=AssertionError("Unexpected live database connection")
        )
        self.create = Mock()
        self.events: list[str] = []
        self.rows: list[tuple[object, ...]] = []
        self.pending: list[tuple[object, ...]] = []
        self.failure_at = 0
        self.connection = MagicMock(spec=sa.Connection)
        driver = self.connection.connection.driver_connection
        cursor = driver.cursor.return_value.__enter__.return_value
        self.copy = cursor.copy
        self.copy.return_value.__enter__.return_value.write_row.side_effect = self.write

    def write(self, row: tuple[object, ...]) -> None:
        if len(self.pending) + 1 == self.failure_at:
            msg = "late writer failure"
            raise RuntimeError(msg)
        self.pending.append(row)
        self.events.append("write")

    @contextmanager
    def begin(self) -> Generator[MagicMock]:
        self.pending.clear()
        try:
            with patch.object(
                sa.Table, "create", autospec=True, side_effect=self.create
            ):
                yield self.connection
        except (ValueError, RuntimeError):
            self.events.append("rollback")
            raise
        else:
            self.events.append("commit")
            self.rows.extend(self.pending)


@pytest.fixture
def database(monkeypatch: pytest.MonkeyPatch) -> RecordingDatabase:
    database = RecordingDatabase()
    monkeypatch.setattr(psycopg, "connect", database.blocked)
    monkeypatch.setattr(psycopg2, "connect", database.blocked)
    monkeypatch.setattr(PostgresResource, "begin", database.begin)
    read = mg._read

    def track(source: mg._Source) -> Generator[gpd.GeoDataFrame]:
        database.events.append(f"open {source.state}")
        try:
            with closing(read(source)) as frames:
                for frame in frames:
                    check_layout(frame, source.layer)
                    database.events.append(f"batch {len(frame)}")
                    yield frame
        finally:
            database.events.append(f"close {source.state}")

    monkeypatch.setattr(mg, "_read", track)

    return database


@pytest.mark.parametrize("layer", ["fm", "sip"])
@pytest.mark.parametrize("failure", ["reader", "count", "writer"])
def test_manager_rollback_and_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    layer: mg.Layer,
    failure: str,
    database: RecordingDatabase,
) -> None:
    monkeypatch.setattr(mg, "_BATCH_SIZE", 2)
    paths = {}
    for state in ("01", "02"):
        frame = observations(state, layer)
        paths[state] = write_state(
            tmp_path, state, members(tmp_path, state, layer, frame)
        )

    size = len(frame)
    if failure == "reader":
        frame.loc[size - 1, "CVEGEO"] = "wrong"
        write_state(tmp_path, "02", members(tmp_path, "02", layer, frame))
    elif failure == "count":
        # One extra physical SHX entry. GDAL reads only the declared entries.
        contents = members(tmp_path, "02", layer, frame)
        contents[f"02_fixture/02{layer}.shx"] += bytes(8)
        write_state(tmp_path, "02", contents)

    if failure == "writer":
        database.failure_at = size * 2
    resource = PostgresResource(
        host="invalid", port=0, user="", password="", database=""
    )
    manager = PostgresIOManager(postgres_resource=resource, batch_size=1)
    table = f"mg_2020_{layer}_prepared"
    context = Mock(definition_metadata={"schema": "staging", "table": table})
    output = mg.mg_batches(paths, layer)
    match = {
        "reader": "cvegeo",
        "count": "Row count mismatch",
        "writer": "late writer failure",
    }
    with pytest.raises((RuntimeError, ValueError), match=match[failure]):
        manager.handle_output(context, output)
    assert database.events.count("commit") == 1
    assert database.events[-2:] == ["close 02", "rollback"]
    assert database.events.count("write") == 2 * size - int(failure != "count")
    assert database.copy.call_count == database.create.call_count == 1
    assert not database.rows
    context.add_output_metadata.assert_not_called()

    database.events.clear()
    database.failure_at = 0
    if failure != "writer":
        write_state(
            tmp_path, "02", members(tmp_path, "02", layer, observations("02", layer))
        )
    manager.handle_output(context, output)
    expected = []
    for state in ("01", "02"):
        expected.append(f"open {state}")
        for start in range(0, size, 2):
            batch = min(2, size - start)
            expected.append(f"batch {batch}")
            if state == "01" and start == 0:
                expected.append("commit")  # Schema setup.
            expected.extend(["write"] * batch)
        expected.append(f"close {state}")
    assert database.events == [*expected, "commit"]
    assert database.copy.call_count == database.create.call_count == 2
    staged = database.create.call_args.args[0]
    assert staged.fullname == f"staging.{table}"
    assert [(c.name, str(c.type).lower()) for c in staged.columns] == [
        (name, sql_type(name)) for name in COLUMNS[layer]
    ]
    assert len(database.rows) == 2 * size
    assert all(
        shapely.get_srid(shapely.from_wkb(row[-1])) == 6372 for row in database.rows
    )
    context.add_output_metadata.assert_called_once_with(
        {
            "schema": "staging",
            "table": table,
            "relation": f"staging.{table}",
            "geometry_column": "geometry",
            "row_count": 2 * size,
        }
    )
    database.blocked.assert_not_called()


@pytest.mark.parametrize("layer", ["fm", "sip"])
def test_model_retry_after_commit(
    tmp_path: Path, layer: mg.Layer, database: RecordingDatabase
) -> None:
    states = [f"{i:02d}" for i in range(1, 33)]
    paths = {}
    for state in states:
        frame = observations(state, layer)
        paths[state] = write_state(
            tmp_path, state, members(tmp_path, state, layer, frame)
        )

    resource = PostgresResource(
        host="invalid", port=0, user="", password="", database=""
    )
    manager = PostgresIOManager(postgres_resource=resource)
    files = [file for file in load_manifest() if file.reader == "geometry"]
    assets = build_assets(files, READERS, project_root=tmp_path)
    asset = next(a for a in assets if a.key.path == ["staging", "mg", "2020", layer])
    context = Mock(definition_metadata=asset.get_asset_spec().metadata)
    manager.handle_output(context, asset(paths))
    assert database.events[-1] == "commit"
    assert database.events.count("commit") == 2  # Schema and table.
    database.events.clear()

    # Replay the committed COPY rows, interrupt the model and retry only its SQL.
    prepared = pd.DataFrame(database.rows, columns=COLUMNS[layer], dtype=object)
    sql = model_sql(layer).replace('"staging".', "")
    with sqlite_database() as connection:
        prepared.to_sql(f"mg_2020_{layer}_prepared", connection, index=False)
        connection.set_progress_handler(lambda: 1, 1)
        with pytest.raises(sqlite3.OperationalError, match="interrupted"):
            connection.execute(sql)
        connection.set_progress_handler(None, 0)
        result = connection.execute(sql)
        assert [c[0] for c in result.description] == public_columns(layer)
        rows = result.fetchall()
    assert not database.events
    assert database.copy.call_count == database.create.call_count == 1
    counts = Counter(prepared["cvegeo"].str[:2])
    assert counts == dict.fromkeys(states, len(frame))
    assert Counter(row[0][:2] for row in rows) == counts
    assert Counter(rows) == Counter(
        prepared[public_columns(layer)].itertuples(index=False, name=None)
    )
