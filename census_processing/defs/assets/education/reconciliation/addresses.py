"""Address evidence and automatic point eligibility across the two Juárez cycles."""

from __future__ import annotations

import re
import unicodedata
from collections import defaultdict
from typing import TYPE_CHECKING, NamedTuple

import pandas as pd

from census_processing.defs.assets.education.reconciliation import selection
from census_processing.readers.formato_911 import KEY

if TYPE_CHECKING:
    from collections.abc import Hashable, Iterable, Iterator, Mapping

    import geopandas as gpd


class Address(NamedTuple):
    """An interpretation of one frontage. None means that detail is unknown."""

    street: str | None = None
    road_type: str | None = None
    exterior: str | None = None
    exterior_suffix: str | None = None
    interior: str | None = None
    interior_suffix: str | None = None


class Reading(NamedTuple):
    method: str
    principal: Address
    cross: Address | None
    report: dict[str, bool | None]
    catalogue: dict[str, bool | None]
    cross_match: bool | None
    supported: bool


_ABBREVIATIONS = {
    "AV": "AVENIDA",
    "AVDA": "AVENIDA",
    "CLL": "CALLE",
    "BLVD": "BOULEVARD",
    "BULEVAR": "BOULEVARD",
    "BVD": "BOULEVARD",
    "CALZ": "CALZADA",
    "CARR": "CARRETERA",
    "PRIV": "PRIVADA",
    "NTE": "NORTE",
    "PTE": "PONIENTE",
    "OTE": "ORIENTE",
    "INTERIOR": "INT",
}
_ROADS = {"AVENIDA", "CALLE", "BOULEVARD", "CALZADA", "CARRETERA", "PRIVADA", "RETORNO"}
_GENERIC = {
    "",
    "DOMICILIO",
    "DOMICILIO CONOCIDO",
    "CONOCIDO",
    "SIN NOMBRE",
    "SIN CALLE",
    "SIN DOMICILIO",
    "SIN DIRECCION",
    "SIN DATOS",
    "NO DISPONIBLE",
    "NO ESPECIFICADO",
    "S D",
    "N A",
    "NA",
    "NINGUNO",
    "NINGUNA",
    "NINGUNO NINGUNO",
    "DESCONOCIDO",
}
_NUMBER = re.compile(r"([0-9]+) *([A-Z]?)$")
_INTERSECTION = re.compile(r"\b(?:Y|ESQ(?:UINA)?(?: CON)?)\b")


def _normalize(value: object) -> str:
    if pd.isna(value):
        return ""
    raw = unicodedata.normalize("NFKD", str(value)).encode("ascii", "ignore").decode()
    text = re.sub("[^A-Z0-9]+", " ", raw.upper()).strip()
    text = re.sub(
        r"\b(?:(?:EXT|EXTERIOR) )?(?:SIN NUMERO|SIN NUM|S NUMERO|S NUM|S N|SN)\b",
        "",
        text,
    )
    text = re.sub(r"\b(?:NUMERO|NUM|NO|EXT|EXTERIOR) (?=[0-9])", "", text)
    return " ".join(_ABBREVIATIONS.get(word, word) for word in text.split())


def _number(value: object, suffix: object = None) -> tuple[str | None, str | None]:
    text = _normalize(value)
    match = _NUMBER.fullmatch(text)
    number = match[1].lstrip("0") if match else ""
    part = (match[2] if match else text) or _normalize(suffix)
    return number or None, part if part.isalpha() and part not in _GENERIC else None


def _street(text: str) -> Address:
    first, _, rest = text.partition(" ")
    kind = "CALLE" if first == "C" else first
    road = kind if kind in _ROADS else None
    street = rest if road else text
    if (
        street in _GENERIC
        or street in _ROADS
        or (not road and _NUMBER.fullmatch(street))
    ):
        street = None
    return Address(street, road)


def parse_address(value: object, *, known_street: str | None = None) -> Address:
    """Parse free text, protecting numbered streets and known catalogue names."""
    text, _, unit = (" " + _normalize(value)).partition(" INT ")
    text = text.strip()
    street = _street(text)
    match = _NUMBER.search(text)
    exterior = (None, None)
    if match and (not known_street or street.street != known_street):
        base = text[: match.start()].strip()
        if base not in _ROADS and base != "C":
            street = _street(base)
            exterior = _number(match[0])
    return Address(street.street, street.road_type, *exterior, *_number(unit))


def structured_street(name: object, road_type: object = None) -> Address:
    """Read a street field with a separate type and no building number."""
    text = _normalize(name)
    street = _street(text)
    kind = _normalize(road_type)
    if kind in _GENERIC:
        return street
    return Address(text if text.isdigit() else street.street, kind)


def _source_address(row: Mapping[Hashable, object]) -> Address:
    if row["source"] == "denue":
        street = structured_street(row.get("nom_vial"), row.get("tipo_vial"))
        exterior = _number(row.get("numero_ext"), row.get("letra_ext"))
        interior = _number(row.get("numero_int"), row.get("letra_int"))
    else:
        street = _street(_normalize(row.get("inmueble_c_vialidad_principal")))
        exterior = _number(row.get("inmueble_n_extnum"), row.get("inmueble_c_extalf"))
        interior = _number(row.get("inmueble_n_intnum"), row.get("inmueble_c_intalf"))
    return Address(street.street, street.road_type, *exterior, *interior)


def compare_addresses(left: Address, right: Address) -> dict[str, bool | None]:
    """Compare each component independently. Missing evidence is never a conflict."""
    return {
        field: None if a is None or b is None else a == b
        for field, a, b in zip(Address._fields, left, right, strict=True)
    }


def municipal_readings(value: object) -> Iterator[tuple[str, Address, Address | None]]:
    """Keep the full text even when a conjunction or number admits another reading."""
    text = _normalize(value)
    ordinary = parse_address(text)
    yield "full", ordinary, None
    building, _, _ = text.partition(" INT ")
    whole = _street(building)
    if ordinary.exterior and whole.street:
        yield (
            "numbered_street",
            whole._replace(
                interior=ordinary.interior, interior_suffix=ordinary.interior_suffix
            ),
            None,
        )
    head, _, tail = building.partition(" ")
    if head.isdigit() and int(head) and tail:
        yield (
            "leading_exterior",
            _street(tail)._replace(
                exterior=head.lstrip("0"),
                interior=ordinary.interior,
                interior_suffix=ordinary.interior_suffix,
            ),
            None,
        )
    for separator in _INTERSECTION.finditer(text):
        left = parse_address(text[: separator.start()])
        right = parse_address(text[separator.end() :])
        if left.street and right.street and left.street != right.street:
            yield "principal_first", left, right
            yield "principal_second", right, left


def _reading(
    parts: tuple[str, Address, Address | None],
    report: Address,
    paired: Address,
    sides: set[Address],
) -> Reading:
    method, main, cross = parts
    cross_match = None
    if cross and not main.exterior and cross.exterior:
        main = main._replace(
            exterior=cross.exterior, exterior_suffix=cross.exterior_suffix
        )
    if cross and sides:
        cross_match = any(
            cross.street == side.street
            and compare_addresses(side, cross)["road_type"] is not False
            for side in sides
        )
    actual = compare_addresses(report, main)
    catalogue = compare_addresses(paired, main)
    supported = (
        (actual["street"] is True or catalogue["street"] is True)
        and False not in actual.values()
        and False not in catalogue.values()
        and (cross is None or cross_match is True)
        and (
            method != "leading_exterior" or actual["exterior"] or catalogue["exterior"]
        )
    )
    return Reading(method, main, cross, actual, catalogue, cross_match, bool(supported))


def _add_comparisons(frame: gpd.GeoDataFrame, paired: pd.Series) -> None:
    entries = frame.loc[paired].set_index(KEY).to_dict("index")
    reports = []
    interpretations = []
    for row in frame.to_dict("records"):
        entry = entries.get(tuple(row[k] for k in KEY), {})
        principal = _source_address(entry) if entry else Address()
        report = parse_address(row["domicilio"], known_street=principal.street)
        reports.append(report)
        if row["source"] == "imip":
            streets = {
                _street(_normalize(entry.get(f"inmueble_c_vialidad_{side}")))
                for side in ("izquierda", "derecha")
            }
            sides = {s for s in streets if s.street and s.street != principal.street}
            readings = tuple(
                _reading(parts, report, principal, sides)
                for parts in municipal_readings(row.get("direccion"))
            )
        else:
            # A paired catalogue entry cannot corroborate its own address.
            other = Address() if row["source"] == "sep" and row["paired"] else principal
            readings = (
                _reading(
                    ("structured", _source_address(row), None), report, other, set()
                ),
            )
        interpretations.append(readings)
    frame["report_address"] = reports
    frame["address_readings"] = pd.Series(
        interpretations, index=frame.index, dtype=object
    )
    frame["interpretation_count"] = [
        sum(r.supported for r in group) for group in interpretations
    ]
    # Preserve the ordinary reading and all alternatives on ambiguous evidence.
    frame["candidate_address"] = [
        next((r.principal for r in group if r.supported), group[0].principal)
        if count == 1
        else group[0].principal
        for group, count in zip(
            interpretations, frame["interpretation_count"], strict=True
        )
    ]


def _minimum_buildings(addresses: Iterable[Address]) -> int:
    """Count incompatible buildings on one named street, ignoring interiors.

    Missing types and missing suffixes can fill each other in at one number.
    Unnumbered types can likewise share sites with untyped numbers.
    """
    numbers = defaultdict(set)
    kinds = set()
    for address in addresses:
        if address.road_type:
            kinds.add(address.road_type)
        if address.exterior:
            numbers[address.exterior].add((address.road_type, address.exterior_suffix))
    total = untyped = 0
    for details in numbers.values():
        complete = {(t, s) for t, s in details if t and s}
        types = {t for t, _ in details if t}
        kinds -= types
        types_only = types - {t for t, _ in complete}
        suffixes_only = {s for _, s in details if s} - {s for _, s in complete}
        typed = len(complete) + len(types_only)
        count = max(1, typed, len(complete) + len(suffixes_only))
        total += count
        untyped += count - typed
    return max(1, total + max(0, len(kinds) - untyped))


def _independent_addresses(group: pd.DataFrame) -> Iterator[Address]:
    """Use at most one building per CCT. Retain only undisputed shift details."""
    for _, shifts in group.groupby("clavecct", sort=False):
        addresses = [a for a in shifts["report_address"] if a.street]
        if not addresses:
            continue
        details = []
        for column in zip(*addresses, strict=True):
            known = set(column) - {None}
            details.append(known.pop() if len(known) == 1 else None)
        yield Address(*details)


def _placeholders(
    frame: gpd.GeoDataFrame, min_ccts: int, min_addresses: int
) -> set[tuple[Hashable, Hashable]]:
    found = set()
    # Embedded EWKB SRIDs and Z ordinates play no part in projected distance.
    paired = frame["original_geometry"]
    for (_, x, y), group in frame.groupby(["periodo", paired.x, paired.y], sort=False):
        if group["clavecct"].nunique() < min_ccts:
            continue
        streets = defaultdict(set)
        for address in _independent_addresses(group):
            if address.street:
                streets[address.street].add(address)
        if sum(_minimum_buildings(rows) for rows in streets.values()) >= min_addresses:
            found.add((x, y))
    return found


def screen_points(
    candidates: gpd.GeoDataFrame, *, min_ccts: int = 10, min_addresses: int = 5
) -> gpd.GeoDataFrame:
    """Screen the full two-cycle candidate inventory before filtering any school.

    KEY + candidate_id identify each observation. Require source, paired, nullable
    domicilio and active EPSG:6372 geometry. Read nullable direccion (IMIP),
    inmueble_* (SEP) or DENUE street and number fields when available. Only
    geometry is eligible for distance tests. original_geometry on the paired
    SEP row is reserved for displacement, including rejected placeholders.
    """
    selection.require_crs(candidates)
    result = candidates.copy()
    selection.assess_sites(result)
    paired = result["source"].eq("sep") & result["paired"]
    _add_comparisons(result, paired & result["site_applicable"])
    points = result.geometry
    valid = points.geom_type.eq("Point") & points.is_valid & ~points.is_empty
    positions = points.where(valid)
    result["original_geometry"] = positions.where(paired)
    rejected = _placeholders(result, min_ccts, min_addresses)
    placeholder = pd.MultiIndex.from_arrays([positions.x, positions.y]).isin(rejected)
    reason = pd.Series(index=result.index, dtype="string")
    reason.loc[~valid] = "invalid"
    reason.loc[points.isna()] = "missing"
    reason.loc[placeholder] = "placeholder"
    result["point_rejection"] = reason
    result["geometry"] = points.where(reason.isna())
    return result
