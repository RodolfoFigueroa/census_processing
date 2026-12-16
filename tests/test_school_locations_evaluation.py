"""Independent municipal screening and evaluation on invented records."""

import hashlib
import json
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pytest
from pandas.testing import assert_frame_equal
from shapely.geometry import Point

from census_processing.school_locations import evaluation, predictions


def _reports() -> pd.DataFrame:
    row = dict.fromkeys(predictions.SEP, "")
    row.update(
        clavecct="08ABC0001A",
        nivel="PRIMARIA",
        turno="1",
        n_turno="MATUTINO",
        n_cct="Río",
        domicilio="Calle Sol",
        control="PÚBLICO",
        localidad="0001",
        position="cluster",
        split="reserved",
        site="one",
        subnivel="GENERAL",
    )
    return pd.DataFrame([{**row, "periodo": period} for period in ("I2425", "I2526")])


def _maps() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        {
            "clave": ["08ABC0001A"],
            "nivel": ["PRIMARIA"],
            "turno": ["MATUTINO"],
            "nombre": ["RIO"],
            "direccion": ["SOL 32"],
        },
        geometry=[Point(-106.4, 31.7)],
        crs=4326,
    )


def test_reference_changes_distance_only() -> None:
    reports = _reports()
    source = dict.fromkeys(predictions.DENUE, "")
    source.update(
        id="123",
        nom_estab="RIO 08ABC0001A",
        codigo_act="611122",
        longitud="-106.4",
        latitud="31.7",
    )
    choices, _ = predictions.predict(reports, pd.DataFrame([source]), "2025_05")
    original = choices.copy()
    maps = _maps()
    pairs = evaluation.compare(choices, evaluation.references(reports, maps))
    assert pairs["metres"].dropna().tolist() == [0, 0]
    maps.geometry = [Point(-106.4, 31.8)]
    changed = evaluation.compare(choices, evaluation.references(reports, maps))
    assert changed["metres"].dropna().gt(10000).all()
    assert_frame_equal(original, choices)
    summary = evaluation.summarize(changed)
    assert summary.loc[summary["method"].eq("exact"), "share_le_500"].eq(0).all()
    assert summary.loc[summary["method"].eq("name_address"), "median_m"].isna().all()


@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        ("clave", "08ABC0002A", "no_triple"),
        ("nivel", "PREESCOLAR", "no_triple"),
        ("turno", "UNITARIA", "no_triple"),
        ("nombre", "LUNA", "identity_conflict"),
        ("direccion", "GIRASOL 32", "address_conflict"),
    ],
)
def test_exact_and_compatible_reference(field: str, value: str, expected: str) -> None:
    maps = _maps()
    maps[field] = value
    assert evaluation.references(_reports(), maps)["reference"].eq(expected).all()


def test_occupancy_and_displaced_symbols() -> None:
    reports = _reports()
    maps = _maps()
    assert (
        evaluation.references(reports.head(1), maps)["reference"].item()
        == "uncertain_occupancy"
    )
    reports.loc[0, "domicilio"] = "CALLE LUNA"
    assert evaluation.references(reports, maps)["reference"].eq("possible_move").all()
    symbols = gpd.GeoDataFrame(pd.concat([maps, maps], ignore_index=True))
    assert (
        evaluation.references(_reports(), symbols)["reference"].tolist()
        == ["ambiguous"] * 2
    )
    symbols.loc[1, "turno"] = "VESPERTINO"
    symbols.geometry = [Point(-106.4, 31.7), Point(-106.41, 31.7)]
    assert (
        evaluation.references(_reports(), symbols)["reference"]
        .eq("possible_symbol_offset")
        .all()
    )


def test_overlap_and_replay_maximum() -> None:
    reports = pd.concat(
        [
            _reports(),
            _reports().assign(site="two", clavecct="08ABC0002A", split="exposed"),
        ]
    )
    maps = gpd.GeoDataFrame(pd.concat([_maps(), _maps().assign(clave="08ABC0002A")]))
    refs = evaluation.references(reports, maps)
    assert refs["overlap"].all()
    replay = (
        _reports()
        .iloc[[1, 1, 1]]
        .assign(
            edition=["2025_05", "2025_05", "2024_11"],
            method="exact",
            turno=["1", "2", "1"],
            gap=[25, 50, 100],
        )
    )
    assert evaluation.replay(replay).to_dict() == {"08ABC0001A": 50}


@pytest.mark.parametrize("file", ["predictions.csv", "candidates.csv", "sites.csv"])
def test_freeze_mismatch(tmp_path: Path, file: str) -> None:
    digest = hashlib.sha256(b"original").hexdigest()
    (tmp_path / "predictions.json").write_text(
        json.dumps(
            {"output_sha256": {"predictions.csv": digest, "candidates.csv": digest}}
        )
    )
    (tmp_path / "sites.json").write_text(json.dumps({"sites_sha256": digest}))
    for name in ("predictions.csv", "candidates.csv", "sites.csv"):
        (tmp_path / name).write_bytes(b"changed" if file == name else b"original")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        evaluation.frozen(tmp_path, tmp_path)


def test_review_sample_keeps_abstentions_and_ignores_distances() -> None:
    decisions = _reports().assign(edition="2025_05", method="exact", status="unmatched")
    alternatives = decisions.assign(status="proposed", metres=1000)
    nearer = alternatives.assign(clavecct="08ABC0002A", metres=0)
    sample = evaluation.review_sample(pd.concat([nearer, decisions, alternatives]))
    assert sample["status"].value_counts().to_dict() == {"proposed": 2, "unmatched": 2}
    assert sample["metres"].dropna().tolist() == [1000, 1000]
