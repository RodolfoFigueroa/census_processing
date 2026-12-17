"""Offline verification helpers. No database reads, publication or matching policy."""

from __future__ import annotations

from contextlib import contextmanager
from typing import TYPE_CHECKING
from unittest.mock import patch

import pandas as pd

from census_processing.defs.assets.education.reconciliation import (
    addresses,
    assets,
    evidence,
)
from census_processing.defs.assets.education.reconciliation.normalization import (
    QUALIFIERS,
    school_name,
)
from census_processing.readers.formato_911 import KEY

if TYPE_CHECKING:
    from collections.abc import Generator, Hashable, Iterable, Iterator, Mapping
    from typing import Any

READINGS = {
    "leading": {"leading_exterior"},
    "intersection": {"principal_first", "principal_second"},
    "numbered_street": {"numbered_street"},
}
FAMILIES = (
    "history",
    "confirmed",
    "unconfirmed",
    "numbered_school",
    *READINGS,
    "directory",
)


def numbered(label: str) -> bool:
    words = school_name(label).split()
    return bool(QUALIFIERS.intersection(words)) and any(w.isdigit() for w in words)


@contextmanager
def without(family: str) -> Generator[None]:
    """Mask one input to the asset's ordinary evaluation in an isolated process."""
    assert family in FAMILIES
    readings = addresses.municipal_readings
    site = evidence._compare_site
    candidates = assets.denue_candidates

    def masked_site(
        row: Mapping[Hashable, Any],
        paired: addresses.Address,
        relations: list[dict],
        faces: dict,
        schools: dict,
    ) -> dict:
        facts = site(row, paired, relations, faces, schools)
        if family == "history" or family == (
            "confirmed" if facts["principal_face"] else "unconfirmed"
        ):
            facts.update(
                campus_matches=(),
                campus_support=False,
                campus_blocks=(),
                campus_count=0,
            )
        return facts

    def filtered(value: object) -> Iterator:
        return (item for item in readings(value) if item[0] not in READINGS[family])

    if family in READINGS:
        # Only suppress IMIP alternatives. DENUE has a separate report-address reading.
        with patch.object(addresses, "municipal_readings", filtered):
            yield
    elif family == "directory":
        with patch.object(
            assets, "denue_candidates", lambda *args: candidates(*args).iloc[:0]
        ):
            yield
    elif family == "numbered_school":
        match = evidence._campus_match
        with patch.object(
            evidence, "_campus_match", lambda a, b: not numbered(b) and match(a, b)
        ):
            yield
    else:
        with patch.object(evidence, "_compare_site", masked_site):
            yield


def compare(before: pd.DataFrame, after: pd.DataFrame) -> pd.DataFrame:
    """Compare coordinates when restoring evidence, regardless of provider."""
    left, right = (frame.set_index(KEY).sort_index() for frame in (before, after))
    assert left.index.is_unique
    assert left.index.equals(right.index)
    old, new = left["geometry"].notna(), right["geometry"].notna()
    return pd.DataFrame(
        {
            "correspondence_gain": ~left["credible"] & right["credible"],
            "correspondence_loss": left["credible"] & ~right["credible"],
            "location_gain": ~old & new,
            "location_loss": old & ~new,
            "move": old & new & left["geometry"].ne(right["geometry"]),
        }
    )


def _signals(row: dict) -> dict:
    history = bool(row.get("campus_support"))
    readings = (row.get("address_readings") or ()) if row["source"] == "imip" else ()
    municipal = {r["method"] for r in readings if r["supported"]}
    return {
        "credible": row["credible"],
        "identity_conflict": bool(
            row.get("competing_identity")
            or row.get("code_conflict")
            or str(row["name_comparison"]).endswith("_conflict")
        ),
        "position_conflict": bool(row["dispute"] or row.get("competing_candidates")),
        "confirmed": history and row.get("principal_face"),
        "unconfirmed": history and not row.get("principal_face"),
        "numbered_school": any(
            obs["cvegeo"] in (row.get("campus_blocks") or ())
            and numbered(obs["designation"])
            for obs in row.get("campus_matches") or ()
        ),
        "intersection_read": any(r["cross"] for r in readings),
        "directory_intersection": "intersection" in (row.get("denue_evidence") or ()),
        "full": "full" in municipal,
        **{label: bool(methods & municipal) for label, methods in READINGS.items()},
        "directory": bool(
            row.get("denue_support") or (row["source"] == "denue" and row["credible"])
        ),
    }


def reduce_reports(inventory: pd.DataFrame, records: Iterable[dict]) -> pd.DataFrame:
    """Rebuild outcomes from transient diagnostics before attaching report measures."""
    labels = [
        "decision_geometry",
        "paired_postal_code",
        "location_source",
        "location_reason",
        "report_confidence",
        "outcome",
        "dispute",
    ]
    rows = pd.DataFrame(
        {k: row[k] for k in KEY + labels} | _signals(row) for row in records
    )
    facts = rows.drop(columns=labels).groupby(KEY).any()
    repeated = rows[KEY + labels].drop_duplicates().set_index(KEY)
    reduced = repeated.join(facts).rename(columns={"decision_geometry": "geometry"})
    reduced["located"] = reduced["geometry"].notna()
    assert reduced["located"].equals(reduced["outcome"].eq("located"))
    assert (
        reduced["outcome"]
        .eq("candidate_identified")
        .equals(reduced["credible"] & ~reduced["located"])
    )
    assert (
        reduced["outcome"]
        .eq("unmatched")
        .equals(~reduced["credible"] & ~reduced["located"])
    )
    expected = inventory.set_index(KEY)
    assert expected.index.is_unique
    assert expected.index.sort_values().equals(reduced.index.sort_values())
    result = expected.join(reduced).reset_index()
    result["postal"] = (
        result["paired_postal_code"]
        .astype("string")
        .str.strip()
        .replace("^0*$", "unknown", regex=True)
        .fillna("unknown")
    )
    result["provider"] = (
        result["location_source"].astype("string").str.partition("/")[0].fillna("none")
    )
    return result


def summary(group: pd.DataFrame) -> dict:
    total = len(group)
    counts = {"reports": total, "ccts": group["clavecct"].nunique()}
    for outcome in ("candidate_identified", "unmatched"):
        n = int(group["outcome"].eq(outcome).sum())
        counts[outcome] = n
        counts[f"{outcome}_rate"] = n / total if total else None
    for label, field in (("correspondence", "credible"), ("location", "located")):
        n = int(group[field].sum())
        counts[label] = n
        counts[f"{label}_rate"] = n / total if total else None
        schools = group.groupby("clavecct")[field].agg(["all", "any"])
        complete = int(schools["all"].sum())
        some = int(schools["any"].sum())
        counts[f"{label}_complete"] = complete
        counts[f"{label}_partial"] = some - complete
        counts[f"{label}_none"] = len(schools) - some
    for label, field in (("pupils", "insc_t"), ("rooms", "aula_u_t")):
        amount = int(group[field].sum())
        covered = int(group.loc[group["located"], field].sum())
        counts[label] = amount
        counts[f"{label}_located"] = covered
        missing = int(group.loc[~group["located"], field].sum())
        counts[f"{label}_rate"] = covered / amount if amount else None
        counts[f"{label}_missing"] = missing
        assert amount == covered + missing
    return counts
