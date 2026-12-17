import json
from unittest.mock import Mock, patch

import geopandas as gpd
import pandas as pd
import pytest
from shapely import Point, box, set_srid
from sqlalchemy.engine import Connection

from census_processing.defs.assets.education.reconciliation.assets import (
    REPORT_SQL,
    load_inputs,
)
from census_processing.defs.assets.education.reconciliation.selection import (
    unresolved_decisions,
    validate_decisions,
)
from census_processing.readers.formato_911 import KEY
from tests.education_sql import stage_education
from tests.formato_911_helpers import report
from tests.sql_helpers import render_sql, sqlite_database, sqlite_sql


@pytest.fixture
def reports() -> pd.DataFrame:
    base = report(cve_loc="080370001", clavecct="08DST0041A", turno="01")
    rows = [
        base | {"nivel": "SECUNDARIA", "subnivel": "NEW", "aula_u_t": None},
        base | {"nivel": "SECUNDARIA", "turno": "02", "insc_t": 335},
        base | {"nivel": "PREESCOLAR", "periodo": "I2526", "clavecct": "08AAA0001A"},
        base
        | {"subnivel": "PRIMARIA CONAFE", "aula_u_t": 0, "aula_aexi": 0, "gpos_t": 1},
        base | {"cve_loc": "080280001"},
        base | {"periodo": "I2324"},
        base | {"nivel": "OTRO"},
    ]
    with sqlite_database() as db:
        stage_education(db, pd.DataFrame(rows))
        scoped = pd.read_sql(sqlite_sql(REPORT_SQL), db)
        published = pd.read_sql(render_sql("{{ sep_classroom_reports() }}"), db)
    pd.testing.assert_frame_equal(scoped, published.iloc[:4])
    assert len(scoped) == 4
    return scoped


def test_empty_lookups_preserve_inventory(reports: pd.DataFrame) -> None:
    with sqlite_database() as db:
        stage_education(db, reports)
        catalogue = gpd.read_postgis(
            "select * from staging.sep_centros_trabajo_prepared",
            db,
            geom_col="geometry",
        )
        imip = gpd.read_postgis(
            "select * from staging.imip_prepared", db, geom_col="geometry"
        )
    with (
        patch.object(pd, "read_sql", return_value=reports.copy()) as inventory,
        patch.object(
            gpd, "read_postgis", side_effect=[catalogue, imip]
        ) as observations,
    ):
        connection = Mock(spec=Connection)
        loaded, entries, municipal = load_inputs(connection)
        inventory.assert_called_once_with(REPORT_SQL, connection)
    assert entries.empty
    assert municipal.empty
    assert entries.crs == municipal.crs == 6372
    for call, table in zip(
        observations.call_args_list,
        ["sep_centros_trabajo_prepared", "imip_prepared"],
        strict=True,
    ):
        assert f"from staging.{table}" in call.args[0]
        assert json.loads(call.kwargs["params"]["ccts"]) == ["08DST0041A", "08AAA0001A"]

    decisions = unresolved_decisions(loaded)
    pd.testing.assert_frame_equal(loaded, reports)
    pd.testing.assert_frame_equal(decisions[KEY], reports[KEY])
    assert decisions.active_geometry_name == "geometry"
    assert decisions.crs == 6372
    assert decisions.geometry.isna().all()
    assert decisions["location_status"].eq("unresolved").all()
    assert decisions["location_reason"].notna().all()
    assert decisions["location_source"].isna().all()
    assert decisions["location_displacement_m"].isna().all()


def test_reject_invalid_inventory_before_lookups(reports: pd.DataFrame) -> None:
    with (
        patch.object(pd, "read_sql") as read,
        patch.object(gpd, "read_postgis") as lookup,
    ):
        for invalid in [
            reports.drop(columns="insc_t"),
            reports.assign(turno=1),
            reports.assign(clavecct=None),
            reports.assign(cve_loc=None),
            reports.assign(classroom_count_missing=None),
            pd.concat([reports, reports]),
        ]:
            read.return_value = invalid
            with pytest.raises(ValueError, match=r"column|key|locality"):
                load_inputs(Mock(spec=Connection))
        lookup.assert_not_called()


def test_reject_invalid_catalogue(reports: pd.DataFrame) -> None:
    catalogue = gpd.GeoDataFrame(
        {
            "catalogue_year": [2024],
            "cv_cct": ["08DST0041A"],
            "c_nombre": [None],
            "tiponivelsub_c_servicion2": [None],
        },
        geometry=[Point(1, 1)],
        crs=6372,
    )
    with (
        patch.object(pd, "read_sql", return_value=reports),
        patch.object(gpd, "read_postgis") as lookup,
    ):
        for invalid in [
            catalogue.to_crs(4326),
            catalogue.set_geometry([set_srid(Point(2, 1), 4326)]),
            catalogue.assign(catalogue_year="2024"),
            catalogue.assign(cv_cct=None),
            pd.concat([catalogue, catalogue]),
        ]:
            lookup.return_value = invalid
            with pytest.raises(ValueError, match=r"EPSG|key"):
                load_inputs(Mock(spec=Connection))


def test_require_exact_decisions(reports: pd.DataFrame) -> None:
    decisions = unresolved_decisions(reports)
    validate_decisions(reports, decisions.iloc[::-1])
    for invalid in [
        decisions.iloc[:-1],
        pd.concat([decisions, decisions.iloc[:1]]),
        pd.concat([decisions, decisions.iloc[:1].assign(turno="03")]),
        decisions.assign(clavecct=None),
        decisions.assign(turno=1),
        decisions.assign(location_reason=None),
        decisions.assign(location_displacement_m=0),
        decisions.assign(candidate_id="private"),
        decisions.drop(columns="location_source"),
        decisions.to_crs(4326),
        decisions.rename_geometry("candidate_point"),
    ]:
        with pytest.raises(ValueError, match=r"key|values|columns|EPSG"):
            validate_decisions(reports, invalid)


def test_selected_points(reports: pd.DataFrame) -> None:
    decisions = unresolved_decisions(reports)
    decisions.loc[0, "location_status"] = "retained"
    decisions.loc[0, "location_source"] = "sep_2024"
    decisions.loc[0, "location_reason"] = "school_identity"
    decisions.loc[0, "location_displacement_m"] = 0
    decisions["geometry"] = gpd.GeoSeries([Point(1, 2)], crs=6372)
    validate_decisions(reports, decisions)
    for invalid in [None, Point(), Point(float("inf"), 1), box(1, 2, 3, 4)]:
        decisions["geometry"] = gpd.GeoSeries([invalid], crs=6372)
        with pytest.raises(ValueError, match=r"values|points"):
            validate_decisions(reports, decisions)
