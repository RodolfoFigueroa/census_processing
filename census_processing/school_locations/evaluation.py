"""Offline Juárez comparison."""

import hashlib
import json
import re
import sys
import unicodedata
from pathlib import Path

import geopandas as gpd
import pandas as pd

from census_processing.readers.formato_911 import KEY
from census_processing.readers.imip import SHIFTS, read_imip
from census_processing.school_locations import inventory

RECORD = Path("feature-capacity-reconciliation/verification")
TRIPLE = ["clavecct", "nivel", "n_turno"]
STRATA = ["nivel", "control", "localidad"]
GROUP = ["edition", "method", "periodo", "position"]
OWNER = "Instituto Municipal de Investigación y Planeación de Ciudad Juárez (IMIP)"


def _verify(path: Path, expected: str) -> None:
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
            msg = f"SHA-256 mismatch for {path}"
            raise ValueError(msg)


def frozen(directory: Path, record: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    manifest = (record / "predictions.json").read_bytes()
    if (directory / "predictions.json").read_bytes() != manifest:
        msg = "Prediction revision differs from the frozen manifest"
        raise ValueError(msg)
    for name, digest in json.loads(manifest)["output_sha256"].items():
        _verify(directory / name, digest)
    split = json.loads((record / "sites.json").read_bytes())
    _verify(record / "sites.csv", split["sites_sha256"])
    return (
        pd.read_csv(directory / "predictions.csv", dtype=str, keep_default_na=False),
        pd.read_csv(record / "sites.csv", dtype=str, keep_default_na=False),
    )


def _normalize(value: str) -> str:
    plain = unicodedata.normalize("NFD", value.upper())
    text = "".join(c for c in plain if not unicodedata.combining(c))
    return " ".join(re.findall("[A-Z0-9]+", text))


def _street_matches(street: str, address: str) -> bool:
    name = re.sub(r"^(CALLE|AVENIDA|BOULEVARD|CERRADA) ", "", street)
    return (
        name not in {"", "SIN NOMBRE", "NINGUNO", "S N"}
        and f" {name} " in f" {address} "
    )


def references(reports: pd.DataFrame, maps: gpd.GeoDataFrame) -> pd.DataFrame:
    """Screen the municipal comparison without using DENUE points or outcomes."""
    points = maps.to_crs(6372).rename(columns={"clave": "clavecct", "turno": "n_turno"})
    points["multiple_symbols"] = (
        points.groupby(["clavecct", "nivel"])["geometry"].transform("nunique").gt(1)
    )
    points["ambiguous"] = points.duplicated(TRIPLE, keep=False)
    fields = [
        *TRIPLE,
        "nombre",
        "direccion",
        "geometry",
        "multiple_symbols",
        "ambiguous",
    ]
    frame = reports.merge(
        points[fields].drop_duplicates(TRIPLE),
        on=TRIPLE,
        how="left",
        validate="many_to_one",
    )
    frame.loc[frame["ambiguous"].isin([True]), "geometry"] = None
    for field in ("n_cct", "domicilio", "nombre", "direccion"):
        frame[field] = frame[field].fillna("").map(_normalize)

    # Treat a newly shared address or symbol across splits as potential exposure.
    shared = pd.Series(data=False, index=frame.index)
    for field in ("direccion", "geometry"):
        links = frame.loc[frame[field].notna() & frame[field].ne("")]
        related = links.groupby(field, sort=False)["split"].transform("nunique").gt(1)
        shared.loc[related.index] |= related
    frame["overlap"] = frame["site"].isin(frame.loc[shared, "site"])
    cycles = frame.groupby(TRIPLE)
    changed = (
        cycles[["n_cct", "domicilio", "localidad", "control", "subnivel"]]
        .transform("nunique")
        .gt(1)
        .any(axis=1)
    )
    address = frame.apply(
        lambda r: _street_matches(r["domicilio"], r["direccion"]), axis=1
    )
    frame["reference"] = "usable"
    for flag, reason in (
        (frame["multiple_symbols"].isin([True]), "possible_symbol_offset"),
        (~address, "address_conflict"),
        (
            frame["n_cct"].ne(frame["nombre"]) | frame["n_cct"].eq(""),
            "identity_conflict",
        ),
        (changed, "possible_move"),
        (cycles["periodo"].transform("nunique").ne(2), "uncertain_occupancy"),
        (frame["geometry"].isna(), "no_triple"),
        (frame["ambiguous"].isin([True]), "ambiguous"),
        (~frame["n_turno"].isin(SHIFTS), "unknown_shift"),
    ):
        frame.loc[flag, "reference"] = reason
    return frame


def compare(predictions: pd.DataFrame, screened: pd.DataFrame) -> pd.DataFrame:
    keep = [*KEY, "site", "split", "reference", "overlap", "geometry"]
    pairs = predictions.merge(
        screened[keep], on=KEY, how="left", validate="many_to_one"
    )
    if pairs["site"].isna().any():
        msg = "Predictions outside the frozen site frame"
        raise ValueError(msg)
    chosen = pairs["status"].eq("proposed")
    points = gpd.GeoSeries(
        gpd.points_from_xy(
            pairs.loc[chosen, "longitud"], pairs.loc[chosen, "latitud"], crs=4326
        ),
        index=pairs.index[chosen],
    )
    pairs["gap"] = points.to_crs(6372).distance(
        gpd.GeoSeries(pairs.loc[chosen, "geometry"], crs=6372)
    )
    pairs["metres"] = pairs["gap"].where(
        pairs["reference"].eq("usable")
        & ~pairs["overlap"]
        & pairs["split"].eq("reserved")
    )
    return pairs


def replay(pairs: pd.DataFrame) -> pd.Series:
    inspected = pairs.query(
        "periodo=='I2526' & position=='cluster' & method=='exact' & edition=='2025_05'"
    )
    return inspected.dropna(subset=["gap"]).groupby("clavecct")["gap"].max()


def _summary(rows: pd.DataFrame) -> dict[str, object]:
    distances = rows["metres"].dropna()
    stats = {
        "reports": len(rows),
        "sites": rows["site"].nunique(),
        "with_candidate": (
            ~rows["reason"].isin(["no_candidate", "generic_name"])
        ).sum(),
        "abstained": rows["status"].ne("proposed").sum(),
        **{
            k: rows["status"].eq(k).sum()
            for k in ("proposed", "competing", "rejected", "unmatched")
        },
        "usable_pairs": len(distances),
        "usable_sites": rows.loc[distances.index, "site"].nunique(),
        "median_m": distances.median(),
        "p90_m": distances.quantile(0.90),
        "p95_m": distances.quantile(0.95),
        "max_m": distances.max(),
    }
    return {
        **stats,
        **{f"share_le_{m}": distances.le(m).mean() for m in (25, 50, 100, 250, 500)},
    }


def summarize(pairs: pd.DataFrame) -> pd.DataFrame:
    results = []
    reserve = pairs.loc[pairs["split"].eq("reserved")]
    for keys in (GROUP, [*GROUP, *STRATA]):
        for group, rows in reserve.groupby(keys):
            results.append(
                {
                    **dict(zip(keys, group, strict=True)),
                    **dict.fromkeys([k for k in STRATA if k not in keys], "all"),
                    **_summary(rows),
                }
            )
    return pd.DataFrame(results)


def review_sample(pairs: pd.DataFrame) -> pd.DataFrame:
    """Sample each stratum independently of reference quality or distance."""
    eligible = pairs["split"].eq("reserved") & pairs["position"].isin(
        ["cluster", "missing"]
    )
    strata = ["edition", "periodo", "nivel", "control", "method", "status"]
    return pairs.loc[eligible].sort_values(KEY).drop_duplicates(strata)


def evaluate(directory: Path, output: Path) -> None:
    predictions, sites = frozen(directory, RECORD)
    inputs = Path("data/input")
    reports = inventory.read_inventory(inputs / "sep")
    frozen_columns = reports.drop(columns="published_geometry")
    split = json.loads((RECORD / "sites.json").read_bytes())
    if (
        hashlib.sha256(
            frozen_columns.to_csv(index=False, lineterminator="\n").encode()
        ).hexdigest()
        != split["inventory_sha256"]
    ):
        msg = "Inventory differs from the frozen site frame"
        raise ValueError(msg)
    frame = reports.merge(
        sites, on=[*KEY, "control", "localidad", "position"], validate="one_to_one"
    )
    refs = references(frame, read_imip(inputs / "imip"))
    other = refs.loc[refs["position"].eq("other") & refs["split"].eq("reserved")]
    preservation = other[
        [*KEY, "control", "localidad", "site", "reference", "overlap"]
    ].copy()
    preservation["sep_gap"] = gpd.GeoSeries(
        other["published_geometry"], crs=6372
    ).distance(gpd.GeoSeries(other["geometry"], crs=6372))
    pairs = compare(predictions, refs)
    output.mkdir(parents=True, exist_ok=True)
    decisions = pairs.drop(columns="geometry")
    for name, table in (
        ("preservation", preservation),
        ("replay", replay(pairs).reset_index()),
        ("evaluation", summarize(pairs).round(4)),
        ("comparisons", decisions),
        ("review", review_sample(decisions)),
    ):
        table.assign(municipal_data_owner=OWNER).to_csv(
            output / f"{name}.csv", index=False
        )


if __name__ == "__main__":
    evaluate(Path(sys.argv[1]), Path(sys.argv[2]))
