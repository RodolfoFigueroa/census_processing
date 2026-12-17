"""Reviewed locations use invented keys, evidence and in-memory staging."""

import csv
from pathlib import Path
from sqlite3 import Connection
from types import SimpleNamespace

import geopandas as gpd
import pandas as pd
import pytest
import yaml
from shapely import Point, box

from census_processing.defs.assets.education.location_corrections import (
    location_corrections_prepared,
)
from census_processing.defs.resources import PathResource
from census_processing.readers.location_corrections import FIELDS
from tests.education_sql import (
    replace_corrections,
    report_sql,
    stage_decision,
    stage_education,
)
from tests.formato_911_helpers import report
from tests.sql_helpers import DBT, render_sql, sqlite_database, sqlite_sql

CSV = Path("education/location_corrections.csv")
REVIEW = {
    "periodo": "I2526",
    "clavecct": "08XYZ9999Z",
    "nivel": "PRIMARIA",
    "turno": "1",
    "expected_name": "José Martí, Plantel 2",
    "expected_address": "Av. Constitución Nte. Ext. 12",
    "longitude": "-106.42",
    "latitude": "31.72",
    "evidence_source": "DENUE_2025-05/fictitious-32",
    "justification": "Site visit confirmed this entrance in August 2025.",
    "boundary_explanation": "",
}
TARGET = report(
    cve_loc="080370001",
    periodo="I2526",
    clavecct=REVIEW["clavecct"],
    n_cct=" JOSE MARTI   PLANTEL 2",
    domicilio="AVENIDA CONSTITUCION NORTE #12",
    insc_t=781,
)
# Independent control coordinates for (-106.42, 31.72) in EPSG:6372.
X, Y = 2079078.266845548, 2189866.8971109176
BOUNDARY = pd.DataFrame(
    {"cvegeo": ["08037"], "geometry": [box(X - 100, Y - 100, X + 100, Y + 100).wkb]}
)


def _load(root: Path, *rows: dict[str, str]) -> gpd.GeoDataFrame:
    path = root / CSV
    path.parent.mkdir(exist_ok=True)
    with path.open("w", newline="") as file:
        writer = csv.DictWriter(file, FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    paths = PathResource(config_path=str(root))
    result = location_corrections_prepared(path_resource=paths)
    assert isinstance(result, gpd.GeoDataFrame)
    return result


def _validate(db: Connection) -> None:
    def run_query(query: str) -> SimpleNamespace:
        return SimpleNamespace(rows=db.execute(sqlite_sql(query)).fetchall())

    render_sql(
        "{{ validate_location_corrections() }}", execute=True, run_query=run_query
    )


def test_asset_source_and_empty_schema(tmp_path: Path) -> None:
    asset = location_corrections_prepared
    assert asset.is_materializable
    assert asset.key.path == ["staging", "education", "location_corrections"]
    assert asset.get_io_manager_key_for_asset_key(asset.key) == "postgres_manager"
    metadata = asset.metadata_by_key[asset.key]
    sources = yaml.safe_load((DBT / "models/sources.yml").read_text())["sources"]
    (source,) = (s for s in sources if s["name"] == "census_staging")
    assert metadata["schema"] == source["schema"] == "staging"
    (table,) = (t for t in source["tables"] if t["name"] == metadata["table"])
    assert table["config"]["meta"]["dagster"]["asset_key"] == asset.key.path

    # Read only the project header so future approved rows do not enter tests.
    with (DBT.parent / "config" / CSV).open() as stream:
        header = stream.readline()
    (tmp_path / CSV).parent.mkdir()
    (tmp_path / CSV).write_text(header)
    paths = PathResource(config_path=str(tmp_path))
    empty = asset(path_resource=paths)
    assert isinstance(empty, gpd.GeoDataFrame)
    assert empty.empty
    fields = [name for name in FIELDS if name not in {"longitude", "latitude"}]
    assert list(empty) == [*fields, "geometry"]
    full = _load(tmp_path, REVIEW)
    assert empty.dtypes.equals(full.dtypes)
    assert full.crs == empty.crs == 6372
    assert full.geometry.iloc[0].distance(Point(X, Y)) < 0.001
    assert full.loc[0, "justification"] == REVIEW["justification"]


@pytest.mark.parametrize("field", FIELDS[:-1])
def test_required_fields(tmp_path: Path, field: str) -> None:
    with pytest.raises(ValueError, match=field):
        _load(tmp_path, REVIEW | {field: "   "})


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("periodo", "2025"),
        ("clavecct", "bad"),
        ("nivel", "INICIAL"),
        ("turno", "MATUTINO"),
        ("longitude", "inf"),
        ("longitude", "-181"),
        ("latitude", "nan"),
        ("latitude", "-106.4"),
        ("latitude", "31,79"),
        ("justification", "?"),
    ],
)
def test_invalid_fields(tmp_path: Path, field: str, value: str) -> None:
    with pytest.raises(ValueError, match="Line 2"):
        _load(tmp_path, REVIEW | {field: value})


def test_missing_malformed_and_contradictory_csv(tmp_path: Path) -> None:
    paths = PathResource(config_path=str(tmp_path))
    with pytest.raises(FileNotFoundError):
        location_corrections_prepared(path_resource=paths)
    for alternate in (REVIEW, REVIEW | {"latitude": "31.76"}):
        with pytest.raises(ValueError, match="duplicate"):
            _load(tmp_path, REVIEW, alternate)
    for malformed in ("", "bad,header", ",".join(FIELDS) + "\nshort,row"):
        (tmp_path / CSV).write_text(malformed)
        with pytest.raises(ValueError, match=r"expected header|malformed row"):
            location_corrections_prepared(path_resource=paths)


@pytest.mark.parametrize(
    ("change", "issue"),
    [
        ({"periodo": "I2425"}, "missing Juárez report"),
        ({"turno": "2"}, "missing Juárez report"),
        ({"cve_loc": "080280001"}, "missing Juárez report"),
        ({"nivel": "SECUNDARIA"}, "missing Juárez report"),
        ({"n_cct": "Jose Marti Plantel 3"}, "school name"),
        ({"domicilio": "AV CONSTITUCION SUR 12"}, "address"),
        ({"domicilio": "AV CONSTITUCION NORTE 13"}, "address"),
        ({"domicilio": "AV CONSTITUCION NORTE INT 12"}, "address"),
        ({"domicilio": "DOMICILIO CONOCIDO"}, "address"),
    ],
)
def test_obsolete_override_fails_pre_hook(
    tmp_path: Path, change: dict[str, str], issue: str
) -> None:
    frame = _load(tmp_path, REVIEW)
    with sqlite_database() as db:
        stage_education(db, pd.DataFrame([TARGET | change]), boundary=BOUNDARY)
        replace_corrections(db, frame.to_wkb())
        with pytest.raises(ValueError, match=issue):
            _validate(db)


def test_duplicate_report_fails_pre_hook(tmp_path: Path) -> None:
    with sqlite_database() as db:
        stage_education(db, pd.DataFrame([TARGET, TARGET]), boundary=BOUNDARY)
        replace_corrections(db, _load(tmp_path, REVIEW).to_wkb())
        with pytest.raises(ValueError, match="duplicate key"):
            _validate(db)


def test_outside_review_requires_explanation(tmp_path: Path) -> None:
    with sqlite_database() as db:
        stage_education(db, pd.DataFrame([TARGET]), boundary=BOUNDARY)
        outside = REVIEW | {"latitude": "31.73"}
        for explanation in ("", "School entrance across the 2020 municipal line."):
            frame = _load(tmp_path, outside | {"boundary_explanation": explanation})
            replace_corrections(db, frame.to_wkb())
            if not explanation:
                with pytest.raises(ValueError, match="boundary conflict"):
                    _validate(db)
                continue
            _validate(db)
            candidate = frame.geometry.iloc[0].wkb
            stage_decision(
                db,
                TARGET,
                (
                    candidate,
                    "corrected",
                    "manual_" + REVIEW["evidence_source"],
                    "manual_exception",
                    None,
                ),
            )
            row = db.execute(report_sql()).fetchone()
            assert row[: len(TARGET)] == tuple(TARGET.values())
            assert row[-5:] == (
                candidate,
                "corrected",
                "manual_" + REVIEW["evidence_source"],
                "manual_exception",
                None,
            )


def test_override_only_affects_the_reviewed_report(tmp_path: Path) -> None:
    reports = [
        TARGET | {"periodo": "I2425"},
        TARGET,
        TARGET | {"turno": "2", "n_turno": "VESPERTINO"},
    ]
    original = Point(X + 30, Y + 40).wkb
    entries = pd.DataFrame(
        [
            {
                "cv_cct": REVIEW["clavecct"],
                "catalogue_year": 2025,
                "geometry": original,
            }
        ]
    )
    with sqlite_database() as db:
        stage_education(db, pd.DataFrame(reports), entries, BOUNDARY)
        sql = report_sql() + " order by periodo, turno"
        stage_decision(
            db, reports[0], (None, "unresolved", None, "missing_identity", None)
        )
        for row in reports[1:]:
            stage_decision(
                db, row, (original, "retained", "sep_2025", "school_identity", 0)
            )
        automatic = db.execute(sql).fetchall()
        assert automatic[1][-4] == "retained"
        correction = _load(tmp_path, REVIEW)
        replace_corrections(db, correction.to_wkb())
        _validate(db)
        validation = sqlite_sql(render_sql("{{ invalid_sep_decisions() }}"))
        assert db.execute(validation).fetchone()[-1] == "missing reviewed point"
        db.execute(
            "delete from staging.sep_location_decisions_prepared "
            "where periodo='I2526' and turno='1'"
        )
        stage_decision(
            db,
            TARGET,
            (
                correction.geometry.iloc[0].wkb,
                "corrected",
                "manual_" + REVIEW["evidence_source"],
                "manual_exception",
                50,
            ),
        )
        assert not db.execute(validation).fetchall()
        reviewed = db.execute(sql).fetchall()
        assert reviewed[::2] == automatic[::2]
        assert reviewed[1][:-5] == automatic[1][:-5]
        assert reviewed[1][-4:] == (
            "corrected",
            "manual_" + REVIEW["evidence_source"],
            "manual_exception",
            pytest.approx(50),
        )
        assert db.execute(
            "select geometry from staging.sep_centros_trabajo_prepared"
        ).fetchall() == [(original,)]
