"""Compare 2020 observations to screened sites. Geography supplies no coordinates."""

from __future__ import annotations

import re
from collections import defaultdict
from difflib import get_close_matches
from itertools import combinations
from typing import TYPE_CHECKING, Any, NamedTuple

from census_processing.defs.assets.education.reconciliation.addresses import (
    Address,
    structured_street,
)
from census_processing.defs.assets.education.reconciliation.normalization import (
    EQUIVALENT,
    compare_names,
    normalized,
    school_name,
)
from census_processing.defs.assets.education.reconciliation.selection import (
    require_crs,
    require_keys,
)
from census_processing.readers.formato_911 import KEY

if TYPE_CHECKING:
    from collections.abc import Hashable, Mapping

    import geopandas as gpd
    import pandas as pd

    from census_processing.defs.assets.education.reconciliation.addresses import Reading


class FaceReading(NamedTuple):
    method: str
    principal: bool
    cross: bool | None


def _matches(address: Address, faces: set[Address]) -> bool:
    return bool(address.street) and any(
        address.street == face.street
        and (
            not face.road_type
            or not address.road_type
            or address.road_type == face.road_type
        )
        for face in faces
    )


def _face_reason(
    principal: Address,
    direct: set[Address],
    references: set[Address],
    *,
    other_frontage: bool,
) -> str:
    streets = {face.street for face in direct if face.street}
    if not principal.street or (not streets and not _matches(principal, references)):
        return "missing_principal" if not principal.street else "missing_faces"
    if _matches(principal, direct):
        return "confirmed"
    if principal.street in streets:
        return "type_conflict"
    if _matches(principal, references):
        return "reference_only"
    if get_close_matches(principal.street, streets, cutoff=0.85):
        return "possible_variation"
    return "possible_frontage" if other_frontage else "unrelated"


def _compare_faces(
    principal: Address, readings: tuple[Reading, ...], faces: list[dict[str, Any]]
) -> dict[str, Any]:
    direct = {face["direct"] for face in faces}
    refs = {ref for face in faces for ref in face["references"]}
    components = tuple(
        FaceReading(
            r.method,
            _matches(r.principal, direct),
            _matches(r.cross, direct) if r.cross else None,
        )
        for r in readings
    )
    # Both orientations of one intersection represent the same pair of streets.
    successful = {
        frozenset((reading.principal, reading.cross))
        for reading, match in zip(readings, components, strict=True)
        if match.principal and match.cross is not False
    }
    reason = _face_reason(
        principal, direct, refs, other_frontage=any(c.principal for c in components)
    )
    linked = any(
        (
            _matches(principal, {face["direct"]})
            and _matches(r.principal, set(face["references"]))
        )
        or (
            _matches(r.principal, {face["direct"]})
            and _matches(principal, set(face["references"]))
        )
        for face in faces
        for r in readings
        if principal.street != r.principal.street
    )
    return {
        "principal_face": reason == "confirmed",
        "face_reason": reason,
        "face_readings": components,
        "face_interpretation_count": len(successful),
        "missing_cross_face": not successful
        and any(c.principal and c.cross is False for c in components),
        "reference_link": linked,
    }


def _designation(label: object) -> str:
    return re.sub(r"^ESCUELA (?:DE EDUCACION )?", "", school_name(label))


def _campus_match(label: str, historical: str) -> bool:
    comparison = compare_names(label, historical, same_service=False)
    if comparison in EQUIVALENT:
        return True
    # An unqualified proper name can also match a named federal/state school.
    # Never turn a numbered designation into a bare number.
    unqualified = re.sub(
        r"^(PREESCOLAR|PRIMARIA|SECUNDARIA) (FEDERAL|ESTATAL) ", "", historical
    )
    return (
        comparison == "alias_review"
        and unqualified != historical
        and compare_names(label, unqualified, same_service=False) in EQUIVALENT
    )


def _compare_site(
    row: Mapping[Hashable, Any],
    paired: Address,
    relations: list[dict[str, Any]],
    faces: dict[str, list[dict[str, Any]]],
    schools: dict[tuple[str, str], list[dict[str, Any]]],
) -> dict[str, Any]:
    report = row["report_address"]
    principal = paired if paired.street else report
    if principal.street == report.street and not principal.road_type:
        principal = principal._replace(road_type=report.road_type)
    first = relations[0] if relations else {}
    covers = [b for b in relations if b["relation"] == "covered"]
    unique = covers[0] if len(covers) == 1 else {}
    block = unique.get("cvegeo")
    if not unique.get("interior") or not isinstance(block, str) or len(block) != 16:
        block = None
    locality = row["cve_loc"]
    readings = row["address_readings"] if row["source"] == "imip" else ()
    details = _compare_faces(principal, readings, faces.get(block, []))
    near = set()
    surrounding = set()
    for b in relations:
        key = b["cvegeo"]
        if not isinstance(key, str) or len(key) != 16 or key == block:
            continue
        group = faces.get(key, [])
        if b["relation"] == "face":
            group = [face for face in group if face["cveft"] in b["face_ids"]]
        else:
            near.add(key)
        if _matches(principal, {face["direct"] for face in group}):
            surrounding.add(key)

    # Count SIP rows once per block, independent of label variants and faces.
    labels = {_designation(row["n_cct"])}
    if row.get("correspondence"):
        labels.add(_designation(row.get("source_name")))
    observations = tuple(
        school
        for key in sorted(near | ({block} if block else set()))
        for school in schools.get((key, row["nivel"]), [])
    )
    matches = tuple(
        obs
        for obs in observations
        if any(_campus_match(label, obs["designation"]) for label in labels)
    )
    sites = {
        obs["cvegeo"]
        for obs in matches
        if obs["cvegeo"].startswith(locality)
        and (obs["cvegeo"] == block or obs["cvegeo"] in surrounding)
    }
    return details | {
        "inside_municipality": first.get("inside_municipality"),
        "boundary_distance_m": first.get("boundary_distance_m"),
        "cover_count": len(covers),
        "block_key": block,
        "locality_match": block.startswith(locality) if block else None,
        "block_relations": tuple(relations),
        "direct_faces": tuple(faces.get(block, [])),
        "surrounding_blocks": tuple(sorted(surrounding)),
        "surrounding_face": bool(surrounding),
        "campus_observations": observations,
        "campus_matches": matches,
        "campus_count": sum(obs["cvegeo"] == block for obs in matches),
        "campus_blocks": tuple(sorted(sites)),
        "campus_support": bool(sites),
    }


def site_evidence(
    candidates: gpd.GeoDataFrame,
    blocks: pd.DataFrame,
    faces: pd.DataFrame,
    schools: pd.DataFrame,
) -> gpd.GeoDataFrame:
    """Enrich screened rows by KEY and candidate_id, retaining unusable points.

    load_spatial_facts returns nullable block relations by EPSG:6372 x/y,
    direct faces by cvegeo/cveft and one row per SIP observation (no unique
    service number). Raw labels and source coordinates remain unchanged.
    """
    require_crs(candidates)
    require_keys(
        candidates,
        [*KEY, "candidate_id"],
        [
            "cve_loc",
            "n_cct",
            "report_address",
            "candidate_address",
            "address_readings",
            "source",
            "paired",
            "correspondence",
            "site_applicable",
        ],
    )
    positions = defaultdict(list)
    for b in blocks.to_dict("records"):
        positions[b["x"], b["y"]].append(b)
    by_block = defaultdict(list)
    for f in faces.to_dict("records"):
        f["direct"] = structured_street(f["nomvial"], f["tipovial"])
        f["references"] = tuple(
            structured_street(f.get(f"nomref{i}"), f.get(f"tipovr{i}"))
            for i in (1, 2, 3)
        )
        by_block[f["cvegeo"]].append(f)
    services = defaultdict(list)
    for obs in schools.to_dict("records"):
        if obs["geografico"] == "Escuela" and obs["condicion"] == "En Operación":
            obs["designation"] = _designation(obs["nomserv"])
            services[obs["cvegeo"], normalized(obs["tipo"])].append(obs)

    catalogue = (
        candidates.loc[candidates["paired"] & candidates["site_applicable"]]
        .set_index(KEY)["candidate_address"]
        .to_dict()
    )
    sites = defaultdict(set)
    names = defaultdict(set)
    results = []
    for row in candidates.to_dict("records"):
        key = tuple(row[k] for k in KEY)
        point = row["geometry"]
        relations = positions[point.x, point.y] if point is not None else []
        facts = _compare_site(
            row, catalogue.get(key, Address()), relations, by_block, services
        )
        results.append((key, facts))
        if not row["site_applicable"]:
            continue
        sites[key].update(facts["campus_blocks"])
        names[key].update(
            obs["designation"]
            for obs in facts["campus_matches"]
            if obs["cvegeo"] in facts["campus_blocks"]
        )
    for key, facts in results:
        facts["competing_campus"] = len(sites[key]) > 1 or any(
            compare_names(a, b, same_service=False).endswith("_conflict")
            for a, b in combinations(names[key], 2)
        )
    result = candidates.copy()
    if results:
        for field in results[0][1]:
            result[field] = [facts[field] for _, facts in results]
    applicable = result["site_applicable"] & result["correspondence"]
    result["campus_qualified"] = [
        bool(facts["campus_support"] and not facts["competing_campus"] and linked)
        for (_, facts), linked in zip(results, applicable, strict=True)
    ]
    return result
