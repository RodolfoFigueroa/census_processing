"""Reserve sites before rule development. Never import the split into a predictor."""

import hashlib
import json
import re
import sys
import unicodedata
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path

import pandas as pd
from scipy.cluster.hierarchy import DisjointSet

from census_processing.readers.formato_911 import KEY
from census_processing.school_locations.denue import (
    ARCHIVES,
    exact_problems,
    identifiers,
    read_sector,
)
from census_processing.school_locations.inventory import (
    CLUSTER,
    read_inventory,
    source_digests,
)

# Named in the handoff, including the CCT printed by DENUE establishment 562284.
EXAMPLES = {"08DST0010H", "08KTV0324E", "08DJN2059L"}
STRATA = ["periodo", "localidad", "control", "nivel", "position"]


def _normalized(value: str) -> str:
    text = unicodedata.normalize("NFD", value.upper())
    plain = "".join(char for char in text if not unicodedata.combining(char))
    return " ".join(re.findall(r"[A-Z0-9]+", plain))


def _point(lon: str | float, lat: str | float) -> tuple[Decimal, Decimal]:
    return Decimal(str(lon)), Decimal(str(lat))


def _links(
    inventory: pd.DataFrame, may: pd.DataFrame
) -> Iterator[tuple[str, tuple[object, ...]]]:
    """Conservative blocking for evaluation only. No inferred school identities."""
    columns = [
        "clavecct",
        "localidad",
        "n_cct",
        "domicilio",
        "position",
        "longitud",
        "latitud",
    ]
    for cct, locality, name, street, position, lon, lat in (
        inventory[columns].fillna("").itertuples(index=False, name=None)
    ):
        if normalized := _normalized(name):
            yield cct, ("name", locality, normalized)
        if normalized := _normalized(street):
            yield cct, ("address", locality, normalized)
        if position == "other":
            yield cct, ("point", *_point(lon, lat))
    for cct, establishment, lon, lat in identifiers(may)[
        ["clavecct", "id", "longitud", "latitud"]
    ].itertuples(index=False, name=None):
        yield cct, ("establishment", establishment)
        if pd.notna(lon) and pd.notna(lat) and _point(lon, lat) != CLUSTER:
            yield cct, ("point", *_point(lon, lat))


def _sites(inventory: pd.DataFrame, may: pd.DataFrame) -> dict[str, str]:
    groups = DisjointSet(inventory["clavecct"].unique())
    first = {}
    for cct, link in _links(inventory, may):
        if cct in groups:
            groups.merge(cct, first.setdefault(link, cct))
    return {cct: min(group) for group in groups.subsets() for cct in group}


def _sample(eligible: pd.DataFrame) -> set[str]:
    """Reserve a third per stratum, rounding up to include rare cases."""
    reserved = set()
    for _, rows in eligible.groupby(STRATA, dropna=False):
        sites = sorted(
            rows["site"].unique(),
            key=lambda site: hashlib.sha256(site.encode()).digest(),
        )
        reserved.update(sites[: (len(sites) + 2) // 3])
    return reserved


def assignments(inventory: pd.DataFrame, may: pd.DataFrame) -> pd.DataFrame:
    frame = inventory[[*KEY, "localidad", "control", "position"]].copy()
    frame["site"] = frame["clavecct"].map(_sites(inventory, may))
    frame["exact_replay"] = frame["clavecct"].isin(
        exact_problems(inventory, may)["I2526"]
    )
    frame["named_example"] = frame["clavecct"].isin(EXAMPLES)
    exposed = frame.loc[frame["exact_replay"] | frame["named_example"], "site"]
    known = frame["site"].isin(exposed)
    reserved = _sample(frame.loc[~known])
    frame["split"] = "development"
    frame.loc[known, "split"] = "exposed"
    frame.loc[frame["site"].isin(reserved), "split"] = "reserved"
    return frame.sort_values(KEY, ignore_index=True)


def _csv(frame: pd.DataFrame) -> bytes:
    return frame.to_csv(index=False, lineterminator="\n").encode()


def freeze(directory: Path, output: Path) -> None:
    digests = source_digests(directory / "sep")
    with (directory / "denue" / ARCHIVES["2025_05"]).open("rb") as stream:
        digests[str(ARCHIVES["2025_05"])] = hashlib.file_digest(
            stream, "sha256"
        ).hexdigest()
    inventory = read_inventory(directory / "sep")
    may = read_sector(directory / "denue", "2025_05")
    sample = _csv(assignments(inventory, may))
    revision = {
        "source_sha256": digests,
        "inventory_sha256": hashlib.sha256(
            _csv(inventory.drop(columns="published_geometry"))
        ).hexdigest(),
        "sites_sha256": hashlib.sha256(sample).hexdigest(),
    }
    output.mkdir(parents=True, exist_ok=True)
    (output / "sites.csv").write_bytes(sample)
    (output / "sites.json").write_text(
        json.dumps(revision, indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    freeze(Path("data/input"), Path(sys.argv[1]))
