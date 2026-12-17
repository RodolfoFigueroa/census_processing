"""Offline verification of the optional export from the production workflow."""

import json
from pathlib import Path
from unittest.mock import patch

import pandas as pd
from shapely import from_wkb

from census_processing.defs.assets.education.reconciliation import diagnostics
from census_processing.defs.assets.education.reconciliation.selection import (
    select_locations,
)
from census_processing.readers.formato_911 import KEY
from tests.test_reconciliation_asset import CORRECTION, INVENTORY, _run
from tests.test_reconciliation_denue_sites import ENTRY, POINT, _evaluate
from tests.test_reconciliation_evidence import COVER, FACE, SERVICE, STREET
from tests.test_reconciliation_selection import CATALOGUE, CCT, IMIP


def _read(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_export_after_full_evaluation(tmp_path: Path) -> None:
    # Nine other CCTs at this location make it a placeholder for both cycles.
    others = INVENTORY.iloc[[0] * 9].assign(
        clavecct=[f"08DPR{i:04}A" for i in range(2, 11)],
        domicilio=[f"Calle Río {i}" for i in range(9)],
    )
    unmatched = INVENTORY.iloc[:1].assign(clavecct="08DPR1111A")
    reports = pd.concat([INVENTORY, others, unmatched], ignore_index=True).assign(
        control="PÚBLICO"
    )
    catalogue = CATALOGUE.iloc[[0] * 10].assign(
        cv_cct=[CCT, *others["clavecct"]], inmueble_cv_codigo_postal="03200"
    )
    imip = pd.concat([IMIP, IMIP.assign(source_record=72)], ignore_index=True)
    inputs = reports, catalogue, imip, CORRECTION
    with patch.object(diagnostics, "records") as export:
        disabled, coverage = _run(*inputs)
    export.assert_not_called()
    assert not list(tmp_path.iterdir())
    full, filtered = tmp_path / "full.jsonl", tmp_path / "school.jsonl"
    for path, options in [(full, {}), (filtered, {"diagnostics_cct": CCT})]:
        actual, metrics = _run(
            *inputs, config={"diagnostics_path": str(path), **options}
        )
        pd.testing.assert_frame_equal(disabled, actual)
        assert metrics == coverage
    assert set(tmp_path.iterdir()) == {full, filtered}

    rows = _read(full)
    school = _read(filtered)
    assert school == [r for r in rows if r["clavecct"] == CCT]
    assert {(r["periodo"], r["turno"]) for r in school} == {
        ("I2425", "1"),
        ("I2425", "2"),
        ("I2526", "1"),
    }
    assert len({tuple(r[k] for k in [*KEY, "candidate_id"]) for r in rows}) == len(rows)
    assert pd.DataFrame(rows).groupby(KEY)["selected"].sum().le(1).all()
    assert all(r["control"] == "PÚBLICO" and r["insc_t"] == 35 for r in rows)
    assert all(
        r["paired_postal_code"] == ("03200" if r["periodo"] == "I2425" else None)
        for r in school
    )
    sep = [r for r in school if r["source"] == "sep"]
    assert len(sep) == 3
    for row in sep:
        assert row["candidate_id"] == f"sep/2024/{CCT}"
        assert row["point_rejection"] == "placeholder"
        assert row["geometry"] is None
        assert row["distances_m"] == {}
        assert row["credible"]
        assert row["confidence"] == "low"
    (empty,) = [r for r in rows if r["clavecct"] == "08DPR1111A"]
    assert empty["candidate_id"] == empty["outcome"] == "unmatched"
    assert empty["source"] is None
    assert empty["candidate_count"] == 0
    assert empty["confidence"] == empty["report_confidence"] == "none"
    assert empty["n_turno"] == "MATUTINO"
    assert empty["paired_postal_code"] is None


def test_review_keeps_alternatives(tmp_path: Path) -> None:
    path = tmp_path / "review.jsonl"
    _run(
        INVENTORY.iloc[:1],
        CATALOGUE,
        IMIP,
        CORRECTION,
        config={"diagnostics_path": str(path)},
    )
    municipal, review, paired = _read(path)
    assert review["selected"]
    assert review["dispute"]
    assert review["candidate_id"] == f"manual/I2425/{CCT}/PRIMARIA/1"
    assert review["report_confidence"] == "low"
    assert review["location_source"] == "manual_survey"
    assert review["location_reason"] == "manual_exception"
    assert review["epsg"] == 6372
    assert review["location_displacement_m"] == 500
    assert from_wkb(review["geometry"]) == CORRECTION.geometry.item()
    assert municipal["decision_geometry"] == review["geometry"]
    assert municipal["direccion"] == "Calle Oriente 7"
    assert municipal["candidate_address"]["street"] == "ORIENTE"
    assert municipal["address_readings"][0]["report"]["street"] is False
    assert municipal["distances_m"][paired["candidate_id"]] == 5
    assert municipal["winner_distance_m"] == 495
    assert paired["same_site_candidates"] == [municipal["candidate_id"]]
    assert paired["site_support"] == "multiple"


def test_repeated_facts_do_not_multiply_observations() -> None:
    reports = INVENTORY.iloc[:1].assign(domicilio=STREET)
    name = reports["n_cct"].item()
    school = SERVICE | {"nomserv": name}
    listing = ENTRY | {"nom_estab": name, "raz_social": f"{CCT} {CCT}", "id": 123}
    rows = _evaluate(
        listing,
        listing | {"edition": "2024_11"},
        identity=(name, "PRIMARIA", CCT),
        street=STREET,
        catalogue={"geometry": POINT, "inmueble_cv_codigo_postal": "00000"},
        imip=({"geometry": POINT, "direccion": STREET},),
        spatial=((COVER,), (FACE, FACE | {"cveft": 2}), (school, school)),
    )
    decisions, observations = select_locations(reports, rows, CORRECTION.iloc[:0])
    records = list(diagnostics.records(reports, decisions, observations, cct=None))
    older, newer, municipal, catalogue = json.loads(
        json.dumps(records, allow_nan=False)
    )
    assert older["candidate_id"] == "denue/2024_11/123"
    assert newer["candidate_id"] == "denue/2025_05/123"
    assert [t["raw"] for t in older["code_tokens"]] == [CCT, CCT]
    assert catalogue["selected"]
    assert municipal["campus_count"] == 2
    assert municipal["principal_face"]
    assert len(municipal["direct_faces"]) == 2
    assert municipal["face_readings"][0]["method"] == "full"
    assert all(r["same_position_count"] == r["candidate_count"] == 4 for r in records)
    assert all(r["paired_postal_code"] is None for r in records)
