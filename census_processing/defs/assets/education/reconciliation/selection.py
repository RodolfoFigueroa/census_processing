"""Report-level decisions. Source observations and diagnostics stay internal."""

from collections import defaultdict

import geopandas as gpd
import pandas as pd
import shapely
from pandas.api.types import is_integer_dtype, is_string_dtype

from census_processing.defs.assets.education.reconciliation import addresses, premises
from census_processing.defs.assets.education.reconciliation.normalization import (
    EQUIVALENT,
    MISSING,
    normalized,
)
from census_processing.readers.formato_911 import KEY

LOCATION_FIELDS = [
    "geometry",
    "location_status",
    "location_source",
    "location_reason",
    "location_displacement_m",
]


def require_keys(
    frame: pd.DataFrame,
    key: list[str],
    fields: list[str],
    *,
    integer_key: str | None = None,
) -> None:
    """Require unambiguous columns and unique, non-null text or integer keys."""
    missing = set(key + fields).difference(frame.columns)
    if missing or not frame.columns.is_unique:
        msg = f"Missing columns {sorted(missing)} or duplicate column names"
        raise ValueError(msg)
    for name in key:
        column = frame[name]
        check = is_integer_dtype if name == integer_key else is_string_dtype
        if column.isna().any() or (not frame.empty and not check(column)):
            msg = f"Null or incorrectly typed key column {name}"
            raise ValueError(msg)
    if frame.duplicated(key).any():
        msg = f"Duplicate keys for {key}"
        raise ValueError(msg)


def require_crs(frame: gpd.GeoDataFrame) -> None:
    """Spatial frames must use an active, nullable EPSG:6372 geometry column."""
    if (
        not isinstance(frame, gpd.GeoDataFrame)
        or frame.active_geometry_name != "geometry"
        or frame.crs != 6372
    ):
        msg = "Expected active geometry in EPSG:6372"
        raise ValueError(msg)
    # read_postgis infers the frame CRS from only the first non-null EWKB.
    # Points created in GeoPandas may have no embedded SRID (zero).
    if set(shapely.get_srid(frame.geometry.dropna())) - {0, 6372}:
        msg = "Geometry SRID conflicts with EPSG:6372"
        raise ValueError(msg)


def unresolved_decisions(reports: pd.DataFrame) -> gpd.GeoDataFrame:
    """Initialize one unmatched decision per report, preserving all four text keys."""
    decisions = gpd.GeoDataFrame(
        reports[KEY],
        geometry=gpd.GeoSeries(index=reports.index, crs=6372),
    )
    decisions["location_status"] = "unresolved"
    decisions["location_source"] = pd.Series(index=reports.index, dtype="string")
    decisions["location_reason"] = "missing_identity"
    decisions["location_displacement_m"] = pd.Series(index=reports.index, dtype=float)
    validate_decisions(reports, decisions)
    return decisions


def validate_decisions(reports: pd.DataFrame, decisions: gpd.GeoDataFrame) -> None:
    """Check the exact report keys and five public fields before staging.

    Status and reason are required. Only located reports have a point and
    source. Displacement also requires a paired SEP point.
    """
    require_keys(decisions, KEY, LOCATION_FIELDS)
    require_crs(decisions)
    if len(decisions.columns) != len(KEY + LOCATION_FIELDS):
        msg = "Unexpected decision columns"
        raise ValueError(msg)
    expected = pd.MultiIndex.from_frame(reports[KEY])
    actual = pd.MultiIndex.from_frame(decisions[KEY])
    if len(expected) != len(actual) or not actual.isin(expected).all():
        msg = "Decision keys differ from the report inventory"
        raise ValueError(msg)
    status = decisions["location_status"]
    unresolved = status.eq("unresolved")
    if (
        not status.isin(["retained", "corrected", "unresolved"]).all()
        or decisions["location_reason"].isna().any()
        or (unresolved != decisions.geometry.isna()).any()
        or (unresolved != decisions["location_source"].isna()).any()
        or decisions.loc[unresolved, "location_displacement_m"].notna().any()
    ):
        msg = "Missing or inconsistent decision values"
        raise ValueError(msg)
    points = decisions.geometry.dropna()
    if not (points.geom_type.eq("Point") & points.is_valid & ~points.is_empty).all():
        msg = "Expected valid, nonempty selected points"
        raise ValueError(msg)


def _same_address(actual: object, expected: object) -> bool:
    """Reviews require all building and unit details to remain unchanged."""
    left, right = addresses.parse_address(actual), addresses.parse_address(expected)
    return (
        left.street is not None
        and left.street == right.street
        and addresses.compare_addresses(left, right)["road_type"] is not False
        and left[2:] == right[2:]
    )


def _reviews(reports: pd.DataFrame, corrections: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Validate the whole prepared file before joining any review to candidates."""
    require_crs(corrections)
    fields = [
        "expected_name",
        "expected_address",
        "evidence_source",
        "justification",
        "boundary_explanation",
        "geometry",
    ]
    if not corrections.empty:
        fields.append("inside_municipality")
    require_keys(corrections, KEY, fields)
    reviews = corrections[KEY + fields].merge(
        reports[[*KEY, "cve_loc", "n_cct", "domicilio"]], how="left", on=KEY
    )
    for row in reviews.to_dict("records"):
        key = tuple(row[k] for k in KEY)
        name = normalized(row["n_cct"])
        point = row["geometry"]
        inside = row["inside_municipality"]
        if not str(row["cve_loc"]).startswith("08037"):
            issue = "missing Juárez report"
        elif name in MISSING or name != normalized(row["expected_name"]):
            issue = "school name changed or missing"
        elif not _same_address(row["domicilio"], row["expected_address"]):
            issue = "address changed or missing"
        elif not normalized(row["evidence_source"]) or not normalized(
            row["justification"]
        ):
            issue = "missing evidence or justification"
        elif (
            not isinstance(point, shapely.Point) or point.is_empty or not point.is_valid
        ):
            issue = "invalid point"
        elif not isinstance(inside, bool):
            issue = "missing boundary fact"
        elif not inside and not normalized(row["boundary_explanation"]):
            issue = "boundary conflict needs explanation"
        else:
            continue
        msg = f"Invalid correction {key}: {issue}"
        raise ValueError(msg)
    source_id = reviews.set_index(KEY).index.map("/".join)
    return reviews.assign(
        source="manual",
        source_id=source_id,
        candidate_id="manual/" + source_id,
        correspondence=True,
        paired=False,
    )


def _flag(frame: pd.DataFrame, field: str) -> pd.Series:
    """Missing optional evidence supplies neither support nor contradiction."""
    if field not in frame:
        return pd.Series(data=False, index=frame.index)
    return frame[field].astype("boolean").fillna(value=False)


def assess_sites(rows: gpd.GeoDataFrame) -> None:
    """Limit site evidence to the report period, even before choosing a point.

    A missing or rejected coordinate does not invalidate an applicable address.
    """
    dated = ~_flag(rows, "relocation_conflict")
    if "date_compatible" in rows:
        dated &= rows["date_compatible"].astype("boolean").fillna(value=True)
    for field, compare in (
        ("site_valid_from", rows["periodo"].ge),
        ("site_valid_until", rows["periodo"].le),
    ):
        if field in rows:
            dated &= rows[field].isna() | compare(rows[field].astype("string"))
    rows["date_compatible"] = dated
    rows["site_applicable"] = (
        dated
        & ~_flag(rows, "mistaken_identity")
        & ~_flag(rows, "incompatible_premises")
    )


def _assess(rows: gpd.GeoDataFrame) -> None:
    """Separate identity, including shared shifts, from eligibility at this date."""
    assess_sites(rows)
    strong = rows["name_comparison"].isin(EQUIVALENT) & _flag(rows, "level_match")
    independent = _flag(rows, "campus_support") | _flag(rows, "denue_support")
    shared = independent | _flag(rows, "shared_premises")
    address = rows["interpretation_count"].isin([1])
    supported_shift = shared | (
        address & rows["shift_comparison"].isin(["absent", "unknown"])
    )
    directory = rows["source"].isin(["denue"])
    linked = _flag(rows, "denue_correspondence") & _flag(rows, "level_match")
    confirmed = linked & (shared | ~rows["shift_comparison"].isin(["different"]))
    service = _flag(rows, "correspondence") | (strong & supported_shift)
    rows["credible"] = service.where(~directory, confirmed) & ~_flag(
        rows, "mistaken_identity"
    )
    rows["address_support"] = (
        address | _flag(rows, "principal_face") | _flag(rows, "surrounding_face")
    )

    # A catalogue observation linked to a continuing school in its own cycle
    # can supply the other cycle, even if different shifts report the service.
    paired = _flag(rows, "paired")
    established = paired & strong & rows["credible"]
    rows["continuity"] = (
        established.groupby(
            [rows["candidate_id"], rows["clavecct"], rows["nivel"]]
        ).transform("any")
        & strong
    )
    catalogue = rows["source"].isin(["sep"]) & (paired | rows["continuity"])
    municipal = rows["source"].isin(["imip"]) & (strong | shared | address)
    usable = (
        rows["credible"]
        & rows.geometry.notna()
        & rows["point_rejection"].isna()
        & rows["site_applicable"]
    )
    fallback = directory & _flag(rows, "denue_fallback")
    rows["eligible"] = usable & (catalogue | municipal | fallback)
    rows["challenger"] = False
    if "denue_rejection" in rows:
        rows["challenger"] = (
            usable
            & directory
            & rows["denue_rejection"].isin(["competing_premises"])
            & shared
        )

    rows["confidence"] = "low"
    point = rows["credible"] & rows.geometry.notna()
    rows.loc[(rows["address_support"] | shared) & point, "confidence"] = "moderate"
    rows.loc[
        (independent | rows["source"].isin(["manual"])) & point,
        "confidence",
    ] = "high"
    rows.loc[rows["candidate_id"].eq("unmatched"), "confidence"] = "none"


def _select(rows: gpd.GeoDataFrame) -> None:
    """Evaluate all observations once for each report, preserving input order."""
    records = rows.to_dict("records")
    groups = defaultdict(list)
    for row in records:
        groups[tuple(row[k] for k in KEY)].append(row)
    for group in groups.values():
        premises.evaluate(group)
    for field in (
        "selected",
        "dispute",
        "outcome",
        "confidence",
        "report_confidence",
        "location_reason",
        "winner_distance_m",
    ):
        rows[field] = [row[field] for row in records]
    for field in ("site_support", "same_site_candidates", "competing_candidates"):
        rows[field] = [row.get(field) for row in records]


def _decisions(rows: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Project one selected point or an explicit null decision per report."""
    decisions = rows[[*KEY, "location_reason"]].drop_duplicates()
    winner = rows.loc[rows["selected"]].copy()
    winner["location_status"] = "corrected"
    winner.loc[_flag(winner, "paired"), "location_status"] = "retained"
    source = winner["source"] + "_" + winner["edition"].astype("string")
    identified = winner["source"].isin(["imip", "denue"])
    source.loc[identified] += "/" + winner.loc[identified, "source_id"]
    if "evidence_source" in winner:
        manual = winner["source"].eq("manual")
        source.loc[manual] = "manual_" + winner.loc[manual, "evidence_source"]
    winner["location_source"] = source
    original = rows.loc[_flag(rows, "paired"), [*KEY, "original_geometry"]]
    decisions = decisions.merge(
        winner[[*KEY, "geometry", "location_source", "location_status"]],
        on=KEY,
        how="left",
    ).merge(original, on=KEY, how="left")
    decisions = gpd.GeoDataFrame(decisions, geometry="geometry", crs=6372)
    decisions["location_status"] = decisions["location_status"].fillna("unresolved")
    decisions["location_displacement_m"] = decisions.geometry.distance(
        gpd.GeoSeries(decisions["original_geometry"], crs=6372)
    )
    return decisions[KEY + LOCATION_FIELDS]


def select_locations(
    reports: pd.DataFrame,
    candidates: gpd.GeoDataFrame,
    corrections: gpd.GeoDataFrame,
) -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame]:
    """Return public decisions and in-memory diagnostics for both cycles.

    Supply the full text-keyed inventory, resolved candidates keyed by KEY +
    candidate_id, and prepared corrections with a boundary fact per review.
    Retain distances_m from the PostGIS batch and resolve_sites before using
    DENUE. The selector also accepts screened SEP and IMIP fixtures alone.
    Both spatial inputs use EPSG:6372. Candidate points may be null. Optional
    site_valid_from and site_valid_until bound a site's applicable report
    periods inclusively. Recompute confidence and disputes from current facts.
    """
    require_keys(reports, KEY, ["cve_loc", "n_cct", "domicilio"])
    require_crs(candidates)
    require_keys(
        candidates,
        [*KEY, "candidate_id"],
        [
            "source",
            "source_id",
            "edition",
            "paired",
            "correspondence",
            "name_comparison",
            "level_match",
            "shift_comparison",
            "interpretation_count",
            "point_rejection",
            "original_geometry",
            "geometry",
        ],
    )
    if candidates["source"].eq("manual").any():
        msg = "Manual points must come from validated corrections"
        raise ValueError(msg)
    reviews = _reviews(reports, corrections)
    observations = (
        candidates
        if reviews.empty
        else pd.concat([candidates, reviews], ignore_index=True)
    )
    labels = ["cve_loc", "n_cct", "domicilio"]
    rows = observations.drop(columns=labels, errors="ignore").merge(
        reports[KEY + labels],
        on=KEY,
        how="right",
    )
    rows["candidate_id"] = rows["candidate_id"].fillna("unmatched")
    _assess(rows)
    _select(rows)
    decisions = _decisions(rows)
    validate_decisions(reports, decisions)
    return decisions, rows
