"""Compare directory premises without choosing a coordinate supplier."""

from __future__ import annotations

import re
from collections import defaultdict
from typing import TYPE_CHECKING, Any

from census_processing.defs.assets.education.reconciliation.addresses import (
    Address,
    compare_addresses,
    municipal_readings,
    structured_street,
)
from census_processing.defs.assets.education.reconciliation.normalization import (
    MISSING,
    normalized,
)
from census_processing.defs.assets.education.reconciliation.selection import (
    require_crs,
    require_keys,
)
from census_processing.readers.formato_911 import KEY

if TYPE_CHECKING:
    from collections.abc import Hashable

    import geopandas as gpd

    Row = dict[Hashable, Any]


def _neighborhood(label: object) -> str:
    value = re.sub(r"^(?:COLONIA|COL|FRACCIONAMIENTO|FRACC) ", "", normalized(label))
    return "" if value in MISSING else value


def _street(a: Address, b: Address) -> bool:
    return bool(
        a.street
        and a.street == b.street
        and (not a.road_type or not b.road_type or a.road_type == b.road_type)
    )


def _address_facts(entry: Row, others: list[Row]) -> set[str]:
    """Use the report, paired catalogue and independently linked observations."""
    address = entry["candidate_address"]
    refs = tuple(
        structured_street(entry.get(f"nom_v_e_{i}"), entry.get(f"tipo_v_e_{i}"))
        for i in (1, 2, 3)
    )
    entry["denue_references"] = refs
    facts = set()
    streets = [entry["report_address"]]
    neighborhood = _neighborhood(entry.get("nomb_asent"))
    for row in others:
        if (
            row["paired"]
            and neighborhood
            and neighborhood == _neighborhood(row.get("inmueble_c_nom_asen"))
        ):
            facts.add("neighborhood")
        if row["paired"] or row["correspondence"]:
            streets.append(row["candidate_address"])
    for street in streets:
        if _street(address, street):
            facts.add("street")
            comparison = compare_addresses(address, street)
            if comparison["exterior"] and False not in comparison.values():
                facts.add("building")
        if any(_street(street, ref) for ref in refs):
            facts.add("reference")
    intersections = [
        (principal, cross)
        for _, principal, cross in municipal_readings(entry["domicilio"])
        if cross
    ]
    intersections.extend(
        (r.principal, r.cross)
        for row in others
        if row["source"] == "imip" and row["correspondence"]
        for r in row["address_readings"]
        if r.cross
    )
    if any(
        _street(address, a) and any(_street(b, ref) for ref in refs)
        for a, b in intersections
    ):
        facts.add("intersection")
    return facts


def _shared(address: Address, facts: set[str], conflicts: set[str]) -> bool:
    """Proximity alone cannot explain incompatible buildings or named shifts."""
    # A historical namesake at the listing's own point does not link it to
    # this report. Require a report-specific indication beyond the neighborhood.
    if not facts - {"campus_support", "neighborhood"}:
        return False
    if "competing_campus" in conflicts and not facts & {
        "building",
        "intersection",
        "block",
        "nearby",
    }:
        return False
    if facts & {"building", "intersection", "block", "campus_support", "reference"}:
        return True
    # A type without a named street cannot contradict a matched block face.
    # Preserve the raw disagreement in denue_conflicts and address_readings.
    if not address.street and facts & {"principal_face", "surrounding_face"}:
        conflicts = conflicts - {"road_type"}
    if conflicts & {"street", "road_type", "exterior", "exterior_suffix"}:
        return False
    if "shift" in conflicts:
        return "street" in facts and "nearby" in facts
    return True


def _spatial_facts(
    entry: Row, others: list[Row], facts: set[str], conflicts: set[str]
) -> None:
    facts.update(
        flag
        for flag in ("principal_face", "surrounding_face", "campus_support")
        if entry[flag]
    )
    if entry["competing_campus"]:
        conflicts.add("competing_campus")
    if entry["locality_match"] is False:
        conflicts.add("locality")
    for row in others:
        if not row["correspondence"]:
            continue
        if isinstance(entry["block_key"], str) and isinstance(row["block_key"], str):
            if entry["block_key"] == row["block_key"]:
                facts.add("block")
            else:
                conflicts.add("different_blocks")
        distance = entry["distances_m"].get(row["candidate_id"])
        if distance is not None:
            if distance <= 100:
                facts.add("nearby")
            elif distance > 300:
                conflicts.add("position")


def _compare(entry: Row, others: list[Row]) -> None:
    facts = _address_facts(entry, others)
    conflicts = {
        k
        for reading in entry["address_readings"]
        for comparison in (reading.report, reading.catalogue)
        for k, match in comparison.items()
        if match is False
    }
    if entry["code_conflict"]:
        conflicts.add("code")
    if entry["shift_comparison"] == "different":
        conflicts.add("shift")
    _spatial_facts(entry, others, facts, conflicts)
    entry["denue_evidence"] = tuple(sorted(facts))
    entry["denue_conflicts"] = tuple(sorted(conflicts))
    # Shortened names and spelling repairs depend on an undisputed CCT.
    independent = entry["designation_match"] and entry["name_comparison"] not in {
        "shortened",
        "spelling",
    }
    entry["denue_correspondence"] = entry["code_match"] or (
        independent and bool(facts - {"campus_support"})
    )
    # Preserve school-level correspondence independently of shift confirmation.
    entry["correspondence"] = (
        entry["denue_correspondence"]
        and entry["level_match"]
        and entry["shift_comparison"] != "different"
    )
    entry["shared_premises"] = entry["denue_correspondence"] and _shared(
        entry["candidate_address"], facts, conflicts
    )


def _same_site(a: Row, b: Row) -> bool:
    """Never merge distant changes of premises on establishment ID alone."""
    left, right = a["candidate_address"], b["candidate_address"]
    comparison = compare_addresses(left, right)
    if False in comparison.values():
        return False
    distance = a["distances_m"].get(b["candidate_id"])
    building = bool(comparison["street"] and comparison["exterior"])
    if distance is None:
        return a["source_id"] == b["source_id"] or building
    block = bool(a["block_key"] and a["block_key"] == b["block_key"])
    return (
        distance <= 50
        or (distance <= 100 and bool(comparison["street"]))
        or (distance <= 300 and (block or building))
    )


def _premises(directory: list[Row]) -> list[list[Row]]:
    sites: list[list[Row]] = []
    for entry in sorted(directory, key=lambda row: row["candidate_id"]):
        if not entry["denue_correspondence"] or not entry["site_applicable"]:
            continue
        for site in sites:
            if all(_same_site(entry, obs) for obs in site):
                site.append(entry)
                break
        else:
            sites.append([entry])
    return sites


def _supports(entry: Row, row: Row) -> bool:
    """A broad street match alone cannot bridge separated positions."""
    address = entry["candidate_address"]
    candidates = [r.principal for r in row["address_readings"]]
    same = [other for other in candidates if _street(address, other)]
    building = any(
        address.exterior
        and address.exterior == other.exterior
        and False not in compare_addresses(address, other).values()
        for other in same
    )
    distance = entry["distances_m"].get(row["candidate_id"])
    if distance is None:
        return building and entry["geometry"] is None
    block = bool(entry["block_key"] and entry["block_key"] == row["block_key"])
    if distance > 100:
        return distance <= 300 and (building or block)
    linked = any(
        _street(other, ref) for other in candidates for ref in entry["denue_references"]
    )
    return bool(
        same or linked or block or not address.street or not candidates[0].street
    )


def _resolve(group: list[Row]) -> None:
    directory = [r for r in group if r["source"] == "denue"]
    others = [r for r in group if r["source"] in {"sep", "imip"}]
    applicable = [r for r in others if r["site_applicable"]]
    for entry in directory:
        _compare(entry, applicable)
    sites = _premises(directory)
    # Repetition across shifts or editions adds no independent support.
    strongest = {"building", "intersection", "block", "campus_support", "nearby"}
    supported = [site for site in sites if any(r["shared_premises"] for r in site)]
    specific = [
        site
        for site in supported
        if any(strongest.intersection(r["denue_evidence"]) for r in site)
    ]
    distinguished = specific or supported
    valid = distinguished[0] if len(distinguished) == 1 else []
    for entry in directory:
        entry["denue_competition"] = len(sites) > 1
        if not entry["denue_correspondence"]:
            rejection = "missing_identity"
        elif not entry["date_compatible"]:
            rejection = "date_conflict"
        elif not entry["site_applicable"]:
            rejection = (
                "mistaken_identity"
                if entry.get("mistaken_identity") is True
                else "incompatible_premises"
            )
        elif len(sites) > 1 and not any(entry is obs for obs in valid):
            rejection = "competing_premises"
        elif not entry["shared_premises"]:
            rejection = "insufficient_site"
        elif not entry["level_match"]:
            rejection = "mixed_level"
        else:
            rejection = entry["point_rejection"] if entry["geometry"] is None else None
        entry["denue_rejection"] = rejection
        entry["denue_fallback"] = rejection is None
    for row in others:
        sources = tuple(
            e["candidate_id"]
            for e in valid
            if row["site_applicable"] and e["shared_premises"] and _supports(e, row)
        )
        row["denue_sources"] = sources
        row["denue_support"] = bool(sources)
        row["shared_premises"] = bool(sources)


def resolve_sites(candidates: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Enrich site_evidence + load_distances by report KEY and candidate_id.

    Keep screened nullable EPSG:6372 points, all comparisons and distances_m
    keyed by observation, including other shifts and non-nearby alternatives.
    imip_distance_m summarizes the nearest point at the report level and
    shift. Accept unclassified shifts only in the absence of an exact shift.
    denue_fallback qualifies an observed site. The selector checks whether
    credible SEP or IMIP points are available before using any fallback.
    """
    require_crs(candidates)
    require_keys(
        candidates, [*KEY, "candidate_id"], ["source", "distances_m", "site_applicable"]
    )
    rows = candidates.to_dict("records")
    groups = defaultdict(list)
    for row in rows:
        groups[tuple(row[k] for k in KEY)].append(row)
    for group in groups.values():
        municipal = {
            r["candidate_id"]: r["shift_comparison"]
            for r in group
            if r["source"] == "imip" and r["level_match"] and r["geometry"] is not None
        }
        imip = {cid for cid, shift in municipal.items() if shift == "matching"} or {
            cid for cid, shift in municipal.items() if shift != "different"
        }
        for row in group:
            row["imip_distance_m"] = min(
                (d for cid, d in row["distances_m"].items() if cid in imip),
                default=None,
            )
        _resolve(group)
    result = candidates.copy()
    for field in (
        "denue_support",
        "denue_fallback",
        "denue_correspondence",
        "shared_premises",
        "denue_competition",
        "correspondence",
    ):
        result[field] = [row.get(field, False) for row in rows]
    for field in (
        "denue_sources",
        "denue_evidence",
        "denue_conflicts",
        "denue_references",
        "denue_rejection",
        "imip_distance_m",
    ):
        result[field] = [row.get(field) for row in rows]
    return result
