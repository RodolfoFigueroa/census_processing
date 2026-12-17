"""Internal Juárez directory observations. Geography is evaluated separately."""

import re
from collections import defaultdict
from typing import TYPE_CHECKING, NamedTuple

import geopandas as gpd
import pandas as pd

from census_processing.defs.assets.education.reconciliation.normalization import (
    DESCRIPTORS,
    EQUIVALENT,
    INCOMPLETE,
    LEVELS,
    PREFIXES,
    compare_names,
    normalized,
    school_name,
)
from census_processing.defs.assets.education.reconciliation.selection import (
    assess_sites,
    require_crs,
    require_keys,
)
from census_processing.readers.formato_911 import KEY
from census_processing.readers.imip import SHIFTS

if TYPE_CHECKING:
    from collections.abc import Hashable, Mapping


PREFERRED = {"I2425": "2024_11", "I2526": "2025_05"}
DENUE_SQL = """
    select edition, id, codigo_act, nom_estab, raz_social, cve_ent, cve_mun, cve_loc,
        tipo_vial, nom_vial, numero_ext, letra_ext, numero_int, letra_int,
        tipo_v_e_1, nom_v_e_1, tipo_v_e_2, nom_v_e_2, tipo_v_e_3, nom_v_e_3,
        nomb_asent, fecha_alta, geometry
    from (
        select '2024_11' as edition, * from public.denue_2024_11
        union all
        select '2025_05' as edition, * from public.denue_2025_05
    ) as directory
    where cve_ent = '08' and cve_mun = '037' and codigo_act between 611110 and 611179
"""
_LEVEL = {
    "61111": "PREESCOLAR",
    "61112": "PRIMARIA",
    "61113": "SECUNDARIA",
    "61114": "SECUNDARIA",
    "61117": "MIXED",
}
_CCT = re.compile(r"[0-9]{2}[A-Z]{3}[0-9]{4}[A-Z]")
_WORD = re.compile(r"(?<![^\W_])(?ai:[A-Z0-9]{10})(?![^\W_])")
_SUBSTITUTIONS = {"O": "0", "0": "O", "1": "IL", "I": "1", "L": "1"}
_SCHOOL_PREFIXES = tuple(
    word + " "
    for word in LEVELS
    | {
        "ESCUELA",
        "COLEGIO",
        "INSTITUTO",
        "PLANTEL",
        "TELESECUNDARIA",
        "CENTRO EDUCATIVO",
    }
)
_SHIFT = re.compile(
    r"\b(?:TURNO )?(MATUTIN[OA]|VESPERTIN[OA]|NOCTURN[OA]|DISCONTINU[OA]"
    r"|UNITARIA|MAT|VESP)\b|\bTURNO\b"
)


class CodeToken(NamedTuple):
    field: str
    raw: str
    interpreted: str | None


class Comparison(NamedTuple):
    name_field: str
    name_comparison: str
    designation_match: bool
    code_tokens: tuple[CodeToken, ...]
    code_conflict: bool
    code_match: bool
    source_shift: str
    shift_comparison: str
    correspondence: bool


class Listing(NamedTuple):
    labels: tuple[str, str]
    tokens: tuple[CodeToken, ...]
    shifts: set[str]


def _name_key(label: object) -> str:
    """Only block the search. compare_names checks the complete designation."""
    return "".join(
        word
        for word in school_name(label).split()
        if word not in PREFIXES and word not in DESCRIPTORS
    )


def _interpret(fields: "Mapping[Hashable, object]", known: set[str]) -> Listing:
    tokens = []
    shifts = set()

    def read_code(match: re.Match[str]) -> str:
        raw = match[0]
        value = raw.upper()
        if _CCT.fullmatch(value):
            tokens.append(CodeToken(field, raw, value))
            return " "
        corrections = {
            change
            for i, ch in enumerate(value)
            for replacement in _SUBSTITUTIONS.get(ch, "")
            if _CCT.fullmatch(change := value[:i] + replacement + value[i + 1 :])
        }
        if not corrections:
            return raw
        possible = corrections & known
        tokens.append(
            CodeToken(field, raw, possible.pop() if len(possible) == 1 else None)
        )
        return " "

    def read_shift(match: re.Match[str]) -> str:
        shift = match[1] or "TURNO"
        if shift.endswith("A") and shift != "UNITARIA":
            shift = shift[:-1] + "O"
        shifts.add({"MAT": "MATUTINO", "VESP": "VESPERTINO"}.get(shift, shift))
        return " "

    labels = []
    for field in ("nom_estab", "raz_social"):
        value = fields[field]
        text = _WORD.sub(read_code, value) if isinstance(value, str) else ""
        text = re.sub(r"\b(?:CLAVE|CCT|C C T)\b", " ", normalized(text))
        labels.append(_SHIFT.sub(read_shift, " ".join(text.split())).strip())
    return Listing((labels[0], labels[1]), tuple(tokens), shifts)


def _shift(shifts: set[str], report: object) -> str:
    if not shifts:
        return "absent"
    named = normalized(report)
    if len(shifts) != 1 or not shifts <= SHIFTS or named not in SHIFTS:
        return "unclear"
    return "matching" if named in shifts else "different"


def _other_name_conflicts(reason: str, label: str, selected: str) -> bool:
    """Check the unselected field without treating an owner's name as a school."""
    if reason != "alias_review":
        return reason.endswith("_conflict")
    if not school_name(label).startswith(_SCHOOL_PREFIXES):
        return False
    # A malformed number can be clarified by an independently matching label.
    # Never change an all-digit number or use the repair to establish a match.
    clarified = re.sub(
        r"\b(?:\d+[OIL]\d*|[OIL]\d+)\b",
        lambda match: match[0].translate(str.maketrans("OIL", "011")),
        label,
        count=1,
    )
    return (
        clarified == label
        or compare_names(clarified, selected, same_service=False) not in EQUIVALENT
    )


def _compare(
    listing: Listing, report: "Mapping[Hashable, object]", level: str
) -> Comparison | None:
    cct = report["clavecct"]
    exact = any(t.raw.upper() == cct for t in listing.tokens)
    comparisons = [
        compare_names(report["n_cct"], label, same_service=exact)
        for label in listing.labels
    ]
    # A legal name can identify a different school, or simply name its owner.
    # Use it to resolve a missing or generic label only for explicit designations.
    index = next((i for i, reason in enumerate(comparisons) if reason in EQUIVALENT), 0)
    if comparisons[0] in INCOMPLETE and school_name(listing.labels[1]).startswith(
        _SCHOOL_PREFIXES
    ):
        index = 1
    reason = comparisons[index]
    designation = reason in EQUIVALENT
    if not (exact or designation):
        return None
    # A format repair needs independent designation and level agreement.
    tokens = tuple(
        t
        if t.raw.upper() == t.interpreted
        or (designation and level == report["nivel"] and t.interpreted == cct)
        else t._replace(interpreted=None)
        for t in listing.tokens
    )
    codes = {t.interpreted for t in tokens if t.interpreted}
    other = 1 - index
    conflict = bool(codes) and (
        codes != {cct}
        or (not designation and reason not in INCOMPLETE)
        or _other_name_conflicts(
            comparisons[other], listing.labels[other], listing.labels[index]
        )
    )
    shift = _shift(listing.shifts, report["n_turno"])
    match = cct in codes and not conflict
    return Comparison(
        name_field=("nom_estab", "raz_social")[index],
        name_comparison=reason,
        designation_match=designation,
        code_tokens=tokens,
        code_conflict=conflict,
        code_match=match,
        source_shift="|".join(sorted(listing.shifts)),
        shift_comparison=shift,
        correspondence=match and shift == "matching" and level == report["nivel"],
    )


def _schools(directory: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    require_crs(directory)
    activity = directory["codigo_act"].astype(str)
    levels = activity.str.extract(r"^([0-9]{5})[0-9]$", expand=False).map(_LEVEL)
    scoped = (
        directory.loc[
            levels.notna()
            & directory["edition"].isin(PREFERRED.values())
            & directory["cve_ent"].eq("08")
            & directory["cve_mun"].eq("037")
        ]
        .assign(source_level=levels)
        .rename(columns={"cve_loc": "denue_cve_loc"})
    )
    require_keys(
        scoped, ["edition", "id"], ["nom_estab", "raz_social"], integer_key="id"
    )
    return scoped


def denue_candidates(
    reports: pd.DataFrame, directory: gpd.GeoDataFrame
) -> gpd.GeoDataFrame:
    """One lead per report and DENUE observation, including disputed codes.

    A lead without a usable CCT still needs geography. Optional site_valid_from
    and site_valid_until bound site evidence by inclusive report period. Neither
    publication establishes continuity into I2526. Count repeated establishments
    by source_id once, keeping the two dated observations for site comparison.
    """
    scoped = _schools(directory)
    columns = [*KEY, "n_cct", "n_turno", "cve_loc", "domicilio"]
    inventory = reports[columns].to_dict("records")
    by_code = defaultdict(set)
    by_name = defaultdict(set)
    for i, report in enumerate(inventory):
        by_code[report["clavecct"]].add(i)
        if name := _name_key(report["n_cct"]):
            by_name[name].add(i)
    known = set(by_code)
    rows = []
    for entry in scoped.to_dict("records"):
        listing = _interpret(entry, known)
        possible = set()
        for label in listing.labels:
            possible.update(by_name.get(_name_key(label), ()))
        for token in listing.tokens:
            possible.update(by_code.get(token.interpreted, ()))
        for i in sorted(possible):
            report = inventory[i]
            if entry["source_level"] not in {report["nivel"], "MIXED"}:
                continue
            if evidence := _compare(listing, report, entry["source_level"]):
                rows.append(entry | report | evidence._asdict())
    result = gpd.GeoDataFrame(
        rows,
        columns=[*scoped.columns, *columns, *Comparison._fields],
        geometry="geometry",
        crs=directory.crs,
    )
    result["source"] = "denue"
    result["source_id"] = result["id"].astype(str)
    result["candidate_id"] = "denue/" + result["edition"] + "/" + result["source_id"]
    result["paired"] = False
    result["source_name"] = result["nom_estab"].where(
        result["name_field"].eq("nom_estab"), result["raz_social"]
    )
    result["level_match"] = result["source_level"].eq(result["nivel"])
    _timing(result)
    return result


def _timing(result: gpd.GeoDataFrame) -> None:
    result["preferred_edition"] = result["edition"].eq(result["periodo"].map(PREFERRED))
    result["predates_cycle"] = result["periodo"].eq("I2526")
    assess_sites(result)
    result["repeated"] = False
    dated = result.loc[result["site_applicable"]]
    result.loc[dated.index, "repeated"] = (
        dated.duplicated([*KEY, "source_id"], keep=False) & ~dated["preferred_edition"]
    )
