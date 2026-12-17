"""Report accounting and controlled comparisons on small, offline inputs."""

from unittest.mock import Mock, patch

import geopandas as gpd
import pandas as pd
import pytest
from shapely import Point
from sqlalchemy.engine import Connection

from census_processing.defs.assets.education.reconciliation import assets, diagnostics
from census_processing.readers.formato_911 import KEY
from tests.reconciliation_coverage import (
    FAMILIES,
    compare,
    reduce_reports,
    summary,
    without,
)
from tests.test_reconciliation_asset import CORRECTION, INVENTORY
from tests.test_reconciliation_denue import directory
from tests.test_reconciliation_denue_sites import _pairs
from tests.test_reconciliation_evidence import COVER, FACE, SERVICE
from tests.test_reconciliation_selection import CATALOGUE, IMIP


def _run(inputs: assets._Inputs, *, face: bool = False) -> pd.DataFrame:
    facts = [
        pd.DataFrame([COVER]),
        pd.DataFrame([FACE] if face else []),
        pd.DataFrame([SERVICE | {"nomserv": inputs.reports["n_cct"].iloc[0]}]),
    ]
    with (
        patch.object(assets, "load_spatial_facts", return_value=facts),
        patch.object(pd, "read_sql", side_effect=_pairs),
    ):
        decisions, observations = assets._evaluate(
            Mock(spec=Connection), inputs, {"min_ccts": 10, "min_addresses": 5}
        )
    records = list(
        diagnostics.records(inputs.reports, decisions, observations, cct=None)
    )
    # Additional observations of the same campus must never inflate counts.
    return reduce_reports(
        inputs.reports, [*records, records[0] | {"candidate_id": "another"}]
    )


def test_report_and_school_denominators() -> None:
    inventory = INVENTORY.iloc[:2].assign(insc_t=[120, 45], aula_u_t=[6, 3])
    catalogue = CATALOGUE.assign(geometry=None, inmueble_cv_codigo_postal="00000")
    frame = _run(
        assets._Inputs(
            inventory, catalogue, IMIP, directory({}).iloc[:0], CORRECTION.iloc[:0]
        )
    )
    assert frame["postal"].eq("unknown").all()
    counts = summary(frame)
    assert counts["reports"] == 2
    assert counts["correspondence_complete"] == 1
    assert counts["correspondence_rate"] == 1
    assert counts["location_partial"] == 1
    assert counts["location_rate"] == 0.5
    assert counts["candidate_identified"] == 1
    assert counts["pupils_missing"] == 45
    assert counts["rooms_located"] == 6
    assert summary(frame.loc[frame["turno"].eq("1")])["location_complete"] == 1
    assert summary(frame.loc[frame["turno"].eq("2")])["location_none"] == 1
    empty = summary(frame.iloc[:0])
    assert empty["correspondence_rate"] is None
    assert empty["location_rate"] is None
    assert empty["rooms_rate"] is None


@pytest.mark.parametrize("family", FAMILIES)
def test_mask_in_unified_evaluation(family: str) -> None:
    name = "Primaria Estatal 3002"
    street = "Paseo 12" if family == "numbered_street" else FACE["nomvial"]
    address = {"numbered_street": street, "intersection": f"{street} y Pino"}.get(
        family, f"12 {street}"
    )
    imip = IMIP.assign(
        nombre=name, geometry=gpd.GeoSeries([Point(2, 3)], crs=6372), direccion=address
    )
    inputs = assets._Inputs(
        INVENTORY.iloc[:1].assign(n_cct=name, domicilio=f"{street} 12"),
        CATALOGUE.assign(
            c_nombre=name,
            geometry=gpd.GeoSeries([Point(1000, 1000)], crs=6372),
            inmueble_c_vialidad_principal=street,
            inmueble_c_vialidad_izquierda="Pino",
        ),
        imip,
        directory({}).iloc[:0],
        CORRECTION.iloc[:0],
    )
    if family == "directory":
        inputs = inputs._replace(
            reports=INVENTORY.iloc[:1].assign(
                n_cct="República de Argentina", domicilio="Luna"
            ),
            directory=directory({"geometry": Point(4, 3), "nom_vial": "Luna"}),
            catalogue=CATALOGUE.iloc[:0],
            imip=IMIP.iloc[:0],
        )
    face = family == "confirmed"
    full = _run(inputs, face=face)
    with without(family):
        masked = _run(inputs, face=face)
    signal = family if family != "history" else "unconfirmed"
    assert full[signal].item()
    assert not masked[signal].item()
    delta = compare(masked, full)
    assert delta["correspondence_gain"].item() == (family == "directory")
    assert delta["location_gain"].item() == (
        family
        in {"history", "confirmed", "unconfirmed", "numbered_school", "directory"}
    )


def test_gain_loss_move_and_inventory_mismatch() -> None:
    before = INVENTORY[KEY].assign(
        credible=[False, True, True], geometry=pd.Series([None, "A", "B"])
    )
    after = before.assign(credible=True, geometry=pd.Series([None, None, "C"]))
    changes = compare(before, after.iloc[::-1])
    assert changes.sum().to_dict() == {
        "correspondence_gain": 1,
        "correspondence_loss": 0,
        "location_gain": 0,
        "location_loss": 1,
        "move": 1,
    }
    with pytest.raises(AssertionError):
        compare(before, after.iloc[:2])
