import json
from contextlib import nullcontext
from unittest.mock import Mock, patch

import geopandas as gpd
import pandas as pd
import pytest
from shapely import Point
from sqlalchemy.engine import Connection

import dagster as dg
from census_processing.defs.assets.education.reconciliation import assets
from census_processing.defs.assets.education.reconciliation.selection import (
    LOCATION_FIELDS,
)
from census_processing.readers.formato_911 import KEY
from tests.sql_helpers import render_sql
from tests.test_reconciliation_denue import directory
from tests.test_reconciliation_denue_sites import _pairs
from tests.test_reconciliation_selection import CATALOGUE, IMIP, REPORTS

IDENTITY = json.dumps(
    {
        "min_ccts": 10,
        "min_addresses": 5,
        "rule_version": "juarez-4",
        "catalogue": "abc",
        "corrections": "def",
    }
)
INVENTORY = REPORTS.assign(
    subnivel="PRIMARIA GENERAL",
    insc_t=35,
    aula_u_t=5,
    aula_aexi=6,
    gpos_t=5,
    enrollment_without_classrooms=False,
    conafe_zero_classrooms=False,
    classroom_count_missing=False,
)
CORRECTION = gpd.GeoDataFrame(
    REPORTS.iloc[:1][KEY].assign(
        expected_name=REPORTS["n_cct"].iloc[0],
        expected_address=REPORTS["domicilio"].iloc[0],
        evidence_source="survey",
        justification="Visit",
        inside_municipality=True,
        boundary_explanation=None,
    ),
    geometry=[Point(300, 400)],
    crs=6372,
)


def _run(
    reports: pd.DataFrame,
    catalogue: gpd.GeoDataFrame,
    imip: gpd.GeoDataFrame,
    corrections: gpd.GeoDataFrame,
    *,
    config: dict | None = None,
) -> tuple[gpd.GeoDataFrame, dict]:
    read, write = Mock(spec=Connection), Mock(spec=Connection)
    resource = Mock()
    resource.connect.return_value = nullcontext(read)
    resource.begin.return_value = nullcontext(write)
    read.exec_driver_sql.return_value.scalar_one.return_value = IDENTITY
    asset = assets.sep_location_decisions_prepared
    run_config = {"ops": {asset.op.name: {"config": config}}} if config else None

    def batch(
        sql: str, connection: Connection, *, params: dict | None = None
    ) -> pd.DataFrame:
        assert connection is read
        if sql == assets.REPORT_SQL:
            return reports
        assert params is not None
        if "report_id" in sql:
            return _pairs(sql, connection, params=params)
        return pd.DataFrame(columns=["cvegeo"])

    with (
        patch.object(pd, "read_sql", side_effect=batch) as facts,
        patch.object(
            gpd,
            "read_postgis",
            side_effect=[catalogue, imip, directory({}).iloc[:0], corrections],
        ) as points,
    ):
        result = dg.materialize(
            [asset],
            run_config=run_config,
            resources={
                "postgres_resource": resource,
                "decision_manager": assets.decision_manager,
            },
        )
    read.execution_options.assert_called_once_with(isolation_level="REPEATABLE READ")
    assert " ".join(read.exec_driver_sql.call_args.args[0].split()) == render_sql(
        "{{ sep_reconciliation_identity() }}"
    )
    assert facts.call_count == 5
    assert points.call_count == 4
    assert (
        "ST_Covers(m.geometry, c.geometry) as inside_municipality"
        in points.call_args.args[0]
    )
    resource.begin.assert_called_once()
    operations = write.exec_driver_sql.call_args_list
    assert "geometry(Point, 6372)" in operations[0].args[0]
    assert (
        "delete from staging.sep_location_decisions_prepared" in operations[2].args[0]
    )
    if reports.empty:
        assert len(operations) == 3
    else:
        assert len(operations) == 4
        rows = operations[3].args[1]
        assert len(rows) == len(reports)
        assert set(rows[0]) == set(KEY + LOCATION_FIELDS)
        assert all(
            row["geometry"] is not None or row["location_displacement_m"] is None
            for row in rows
        )
    write.execute.assert_called_once()
    assert write.execute.call_args.args[0].element.comment == IDENTITY
    (event,) = result.get_asset_materialization_events()
    assert event.step_key
    metadata = event.step_materialization_data.materialization.metadata
    assert metadata["input_identity"].value == json.loads(IDENTITY)
    coverage = metadata["coverage"].value
    assert isinstance(coverage, dict)
    return result.output_for_node(event.step_key), coverage


def test_two_cycles_and_shifts() -> None:
    # Both shifts have a credible SEP link. Only one has a municipal coordinate.
    catalogue = CATALOGUE.set_geometry(gpd.GeoSeries([None], crs=6372))
    imip = pd.concat([IMIP, IMIP.assign(source_record=72)])
    reports = INVENTORY.copy()
    reports.loc[2, "clavecct"] = "08DPR0002B"
    decisions, coverage = _run(reports, catalogue, imip, CORRECTION.iloc[:0])
    assert coverage["I2425"] == {
        "reports": 2,
        "correspondence": 2,
        "correspondence_rate": 1,
        "location": 1,
        "location_rate": 0.5,
    }
    assert coverage["I2526"]["reports"] == 1
    assert coverage["I2526"]["correspondence"] == 0
    assert decisions["location_status"].tolist() == [
        "corrected",
        "unresolved",
        "unresolved",
    ]
    other, metadata = _run(
        reports.iloc[::-1], catalogue, imip.iloc[::-1], CORRECTION.iloc[:0]
    )
    pd.testing.assert_frame_equal(decisions, other)
    assert metadata == coverage


@pytest.mark.parametrize("size", [0, 2])
def test_empty_evidence(size: int) -> None:
    decisions, coverage = _run(
        INVENTORY.iloc[:size], CATALOGUE.iloc[:0], IMIP.iloc[:0], CORRECTION.iloc[:0]
    )
    assert decisions.crs == 6372
    assert decisions.geometry.isna().all()
    assert coverage["I2425"]["reports"] == size
    assert coverage["I2526"]["location_rate"] is None
    assert coverage["I2526"]["correspondence_rate"] is None


def test_review() -> None:
    decisions, coverage = _run(INVENTORY.iloc[:1], CATALOGUE, IMIP, CORRECTION)
    assert decisions["location_source"].item() == "manual_survey"
    assert coverage["I2425"]["location"] == 1


def test_invalid_review_stops_before_writing() -> None:
    invalid = CORRECTION.assign(inside_municipality=False)
    with (
        patch.object(assets._DecisionManager, "handle_output") as write,
        pytest.raises(ValueError, match="boundary conflict"),
    ):
        _run(INVENTORY, CATALOGUE, IMIP, invalid)
    write.assert_not_called()
