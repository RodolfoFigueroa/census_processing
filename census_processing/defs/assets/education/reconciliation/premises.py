"""Compare one report's current observations without chaining nearby points."""

from __future__ import annotations

from enum import IntEnum, auto
from itertools import combinations
from typing import TYPE_CHECKING, Any

from census_processing.defs.assets.education.reconciliation import addresses
from census_processing.defs.assets.education.reconciliation.identity import (
    CATALOGUE_YEAR,
)

if TYPE_CHECKING:
    from collections.abc import Hashable

    Row = dict[Hashable, Any]


class Support(IntEnum):
    """Ordered categories, never added up across shifts or editions."""

    IDENTITY = auto()
    ADDRESS = auto()
    INDEPENDENT = auto()
    MULTIPLE = auto()


def _distance(a: Row, b: Row) -> float:
    # Reviews are validated after the PostGIS batch. Small offline fixtures
    # can also supply just EPSG:6372 geometries.
    distances = a.get("distances_m")
    if isinstance(distances, dict) and b["candidate_id"] in distances:
        return distances[b["candidate_id"]]
    return a["geometry"].distance(b["geometry"])


def _links(row: Row, field: str) -> set[str]:
    values = row.get(field)
    return set(values) if isinstance(values, tuple | list | set) else set()


def _directory_link(a: Row, b: Row) -> bool:
    left, right = _links(a, "denue_sources"), _links(b, "denue_sources")
    return bool(left & right or a["candidate_id"] in right or b["candidate_id"] in left)


def _shared_site(a: Row, b: Row) -> bool:
    """Require direct evidence for this separation, even for an outlying pair."""
    distance = _distance(a, b)
    left, right = _links(a, "campus_blocks"), _links(b, "campus_blocks")
    if distance > 300 or (left and right and left.isdisjoint(right)):
        return False
    if left & right or _directory_link(a, b):
        return True
    block = isinstance(a.get("block_key"), str) and a["block_key"] == b.get("block_key")
    match = addresses.compare_addresses(
        a.get("candidate_address", addresses.Address()),
        b.get("candidate_address", addresses.Address()),
    )
    if match["street"] and False in match.values():
        return False
    same_address = match["street"] and False not in match.values()
    if distance <= 50:
        return True
    campus = a.get("campus_support") is True or b.get("campus_support") is True
    if distance <= 100:
        # An agreement between SEP and its own report does not link a
        # different street. The other point needs compatible evidence.
        compatible = match["street"] is None and (
            (a["address_support"] and not a["paired"])
            or (b["address_support"] and not b["paired"])
        )
        return bool(block or same_address or campus or compatible)
    footprint = block and (campus or (same_address and match["exterior"]))
    return bool(footprint or (campus and same_address))


def _support(point: Row, neighbors: list[Row]) -> Support:
    campus = point.get("campus_support") is True
    directory = point.get("denue_support") is True
    # A DENUE provider never corroborates itself. Two editions of SEP (or
    # multiple shifts from IMIP) also remain a single observation source.
    independent = {point["source"], *(row["source"] for row in neighbors)}
    current = point["source"] in {"sep", "imip"} and {"sep", "imip"} <= independent
    if (campus and directory) or current:
        return Support.MULTIPLE
    if campus or directory:
        return Support.INDEPENDENT
    if point["address_support"] or point.get("shared_premises") is True:
        return Support.ADDRESS
    return Support.IDENTITY


def _preference(point: Row) -> tuple[bool, bool, bool, bool, str]:
    preferred = point.get("preferred_edition") is True or (
        point["edition"].startswith(CATALOGUE_YEAR.get(point["periodo"], "-"))
        and point["source"] != "denue"
    )
    return (
        not point["paired"],
        point["source"] != "sep",
        not preferred,
        point["shift_comparison"] != "matching",
        point["candidate_id"],
    )


def _compare(points: list[Row]) -> tuple[dict[str, list[Row]], list[tuple[Row, Row]]]:
    competing = []
    adjacent: dict[str, list[Row]] = {p["candidate_id"]: [] for p in points}
    for a, b in combinations(points, 2):
        if _shared_site(a, b):
            adjacent[a["candidate_id"]].append(b)
            adjacent[b["candidate_id"]].append(a)
        else:
            competing.append((a, b))
    for point in points:
        neighbors = adjacent[point["candidate_id"]]
        point["support"] = _support(point, neighbors)
        point["site_support"] = point["support"].name.lower()
        same = {r["candidate_id"] for r in neighbors}
        point["same_site_candidates"] = sorted(same)
        point["competing_candidates"] = sorted(
            adjacent.keys() - same - {point["candidate_id"]}
        )
        if point["support"] >= Support.INDEPENDENT:
            point["confidence"] = "high"
    return adjacent, competing


def _winner(points: list[Row]) -> tuple[Row | None, bool]:
    """Resolve only a unique strongest site, breaking ties within it."""
    primary = [p for p in points if p["source"] != "denue"]
    providers = primary or [p for p in points if p["eligible"]]
    adjacent, competing = _compare(points)
    if not providers:
        return None, bool(points)
    strongest = max(p["support"] for p in providers)
    best = [p for p in providers if p["support"] == strongest]
    if competing:
        # The whole proposed site must pass every pair's band. In particular
        # the middle observation cannot bridge incompatible endpoints.
        if strongest < Support.INDEPENDENT:
            return None, True
        site = {p["candidate_id"] for p in best}
        for point in best:
            site.update(p["candidate_id"] for p in adjacent[point["candidate_id"]])
        if any(
            a["candidate_id"] in site and b["candidate_id"] in site
            for a, b in competing
        ):
            return None, True
        if any(
            p["support"] >= strongest for p in points if p["candidate_id"] not in site
        ):
            return None, True
    return min(best, key=_preference), bool(competing)


def evaluate(group: list[Row]) -> None:
    """Set transient candidate and report diagnostics after evaluating all sites."""
    review = next((r for r in group if r["source"] == "manual"), None)
    points = [r for r in group if r["eligible"]]
    if not any(p["source"] == "denue" for p in points):
        points.extend(r for r in group if r["challenger"])
    winner, conflict = _winner(points)
    if review:
        conflict |= any(_distance(review, p) > 300 for p in points)
        winner = review
    identified = any(r["credible"] for r in group)
    dispute = conflict and (winner is None or review is not None)
    if winner:
        reason = _reason(winner, conflict=conflict)
        outcome = "located"
    elif identified:
        reason = "competing_premises" if conflict else "unusable_point"
        outcome = "candidate_identified"
    else:
        reason = "missing_identity"
        outcome = "unmatched"
    for row in group:
        if dispute and row["credible"]:
            row["confidence"] = "low"
        row["selected"] = row is winner
        row["winner_distance_m"] = (
            _distance(row, winner) if winner and row["geometry"] is not None else None
        )
        row["dispute"] = dispute
        row["outcome"] = outcome
        row["location_reason"] = reason
    confidence = (
        winner["confidence"]
        if winner
        else max(
            (r["confidence"] for r in group if r["credible"]),
            key=("low", "moderate", "high").index,
            default="none",
        )
    )
    for row in group:
        row["report_confidence"] = confidence


def _reason(point: Row, *, conflict: bool) -> str:
    if point["source"] == "manual":
        return "manual_exception"
    if point["source"] == "denue":
        return "denue_fallback"
    if conflict:
        return "corroborated_position"
    if point.get("campus_support") is True:
        return "campus_agreement"
    if point.get("denue_support") is True:
        return "denue_agreement"
    return "address_agreement" if point["address_support"] else "school_identity"
