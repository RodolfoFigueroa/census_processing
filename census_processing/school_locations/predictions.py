"""Freeze experimental Juárez proposals using only paired SEP and raw DENUE."""

import hashlib
import json
import re
import sys
import unicodedata
from collections import defaultdict
from pathlib import Path

import pandas as pd

from census_processing.readers import centros_trabajo, formato_911
from census_processing.school_locations import denue, inventory

REPORT = [*formato_911.KEY, "position", "control", "localidad"]
CATALOGUE = [
    "c_nombre",
    "inmueble_c_vialidad_principal",
    "inmueble_n_extnum",
    "inmueble_c_extalf",
    "inmueble_n_intnum",
    "inmueble_c_intalf",
    "inmueble_c_nom_asen",
    "inmueble_cv_codigo_postal",
]
SEP = [*REPORT, "n_cct", "domicilio", *CATALOGUE]
SOURCE = ["id", "clee", "longitud", "latitud"]
DENUE = [
    *SOURCE,
    "nom_estab",
    "raz_social",
    "codigo_act",
    "nombre_act",
    "tipo_vial",
    "nom_vial",
    "numero_ext",
    "letra_ext",
    "numero_int",
    "letra_int",
    "nomb_asent",
    "cod_postal",
    "cve_loc",
    "fecha_alta",
]
GENERIC = re.compile(
    r"\b(?:ESCUELA|COLEGIO|INSTITUTO|JARDIN|DE|NINOS|INFANTIL|CENTRO|EDUCATIVO|"
    r"EDUCACION|PRIMARIA|SECUNDARIA|PREESCOLAR|FEDERAL|ESTATAL|GENERAL|TECNICA|"
    r"PARTICULAR|PUBLICA|PRIVADA|SIN|NOMBRE|LA|EL|LOS|LAS|DEL|Y|AC|A C)\b"
)
STREETS = {
    "AV": "AVENIDA",
    "AVDA": "AVENIDA",
    "BLVD": "BOULEVARD",
    "C": "CALLE",
    "PRIV": "PRIVADA",
    "PROL": "PROLONGACION",
}
Row = dict[str, str]


def _normalize(text: str) -> str:
    decomposed = unicodedata.normalize("NFD", text.upper())
    plain = "".join(c for c in decomposed if not unicodedata.combining(c))
    return " ".join(re.findall(r"[A-Z0-9]+", plain))


def _name(text: str) -> str:
    words = _normalize(re.sub(denue.CCT_PATTERN, " ", text.upper()))
    return " ".join(GENERIC.sub(" ", words).split())


def _street(text: str) -> str:
    first, _, rest = _normalize(text).partition(" ")
    return f"{STREETS.get(first, first)} {rest}".strip()


def _number(number: str, letter: str) -> str:
    parts = [_normalize(number), _normalize(letter)]
    return " ".join(s for s in parts if s not in {"", "0", "SIN NUMERO", "SN", "S N"})


def _address(report: Row, source: Row) -> str:
    street = _street(report["domicilio"])
    if _normalize(source["nom_vial"]) in {"", "SIN NOMBRE", "NINGUNO", "SN", "S N"}:
        return "generic_street"
    if street != _street(source["tipo_vial"] + " " + source["nom_vial"]):
        return "street_conflict"
    paired = _street(report["inmueble_c_vialidad_principal"])
    if paired and paired != street:
        return "catalogue_conflict"
    if report["localidad"] != source["cve_loc"]:
        return "locality_conflict"
    for part in ("ext", "int"):
        sep = _number(report[f"inmueble_n_{part}num"], report[f"inmueble_c_{part}alf"])
        raw = _number(source[f"numero_{part}"], source[f"letra_{part}"])
        if sep and raw and sep != raw:
            return f"{part}_conflict"
    return "compatible"


def _service(report: Row, source: Row) -> str:
    code = source["codigo_act"]
    if code in {"611171", "611172"}:
        words = _normalize(source["nom_estab"]).split()
        if report["nivel"] in words and report["clavecct"] in source["printed"].split():
            return "mixed_service_review"
        return "mixed_unsupported"
    if denue.ACTIVITY_LEVELS.get(code[:5]) != report["nivel"]:
        return "incompatible_activity"
    return "compatible"


def _index(sector: pd.DataFrame) -> tuple[dict[str, list[Row]], dict[str, list[Row]]]:
    exact = defaultdict(list)
    names = defaultdict(list)
    for values in (
        sector[DENUE].astype("string").fillna("").itertuples(index=False, name=None)
    ):
        row = dict(zip(DENUE, values, strict=True))
        printed = re.findall(denue.CCT_PATTERN, row["nom_estab"].upper())
        row["printed"] = " ".join(printed)
        for cct in sorted(set(printed)):
            exact[cct].append(row)
        for name in sorted({_name(row["nom_estab"]), _name(row["raz_social"])} - {""}):
            names[name].append(row)
    return exact, names


def _reason(evidence: Row) -> str:
    if evidence["service"] != "compatible":
        return evidence["service"]
    if evidence["method"] == "exact":
        # Replay the historic identifier rule even if address or sector disagrees.
        return ""
    if evidence["name_field"] == "raz_social" and _name(evidence["nom_estab"]):
        return "establishment_name_conflict"
    if evidence["printed"]:
        return "printed_identifier"
    if evidence["sector"] != "compatible":
        return "sector_conflict"
    return "" if evidence["address"] == "compatible" else evidence["address"]


def _assess(report: Row, source: Row, method: str, edition: str) -> Row:
    sector = _normalize(report["control"]) in _normalize(source["nombre_act"]).split()
    evidence = {
        **report,
        **source,
        "edition": edition,
        "method": method,
        "service": _service(report, source),
        "address": _address(report, source),
        "sector": "compatible" if sector else "conflict",
        "name_field": "nom_estab"
        if _name(report["n_cct"]) == _name(source["nom_estab"])
        else "raz_social",
    }
    if method == "exact":
        evidence["name_field"] = "printed_cct"
    evidence["reason"] = _reason(evidence)
    return evidence


def _choose(candidates: list[Row]) -> tuple[str, str, Row]:
    if not candidates:
        return "unmatched", "no_candidate", {}
    eligible = [row for row in candidates if not row["reason"]]
    for row in candidates:
        row["status"] = "rejected"
    if not eligible:
        return "rejected", "|".join(sorted({row["reason"] for row in candidates})), {}
    if len(eligible) > 1:
        for row in eligible:
            row.update(status="competing", reason="multiple_candidates")
        return "competing", "multiple_candidates", {}
    (choice,) = eligible
    if choice["printed"].split().count(choice["clavecct"]) > 1:
        choice["reason"] = "duplicate_identifier"
    elif not choice["longitud"] or not choice["latitud"]:
        choice["reason"] = "missing_point"
    if choice["reason"]:
        return "rejected", choice["reason"], {}
    choice["status"] = "proposed"
    return "proposed", "", {key: choice[key] for key in [*SOURCE, "name_field"]}


def predict(
    reports: pd.DataFrame, sector: pd.DataFrame, edition: str
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """One result per report and method in this edition, plus all candidate evidence."""
    exact, names = _index(sector)
    choices = []
    evidence = []
    for values in (
        reports[SEP].astype("string").fillna("").itertuples(index=False, name=None)
    ):
        report = dict(zip(SEP, values, strict=True))
        name = _name(report["n_cct"])
        for method, rows in (
            ("exact", exact.get(report["clavecct"], [])),
            ("name_address", names.get(name, [])),
        ):
            candidates = [_assess(report, row, method, edition) for row in rows]
            status, reason, proposal = _choose(candidates)
            if method == "name_address" and not name:
                status, reason = "rejected", "generic_name"
            choices.append(
                {
                    **{key: report[key] for key in REPORT},
                    "edition": edition,
                    "method": method,
                    "status": status,
                    "reason": reason,
                    **dict.fromkeys([*SOURCE, "name_field"], ""),
                    **proposal,
                }
            )
            evidence.extend(candidates)
    keys = [*formato_911.KEY, "method"]
    results = pd.DataFrame(choices).sort_values(keys, ignore_index=True)
    cases = pd.DataFrame(evidence)
    if not cases.empty:
        cases = cases.sort_values([*keys, "id"], ignore_index=True)
    return results, cases


def _paired(directory: Path) -> pd.DataFrame:
    reports = inventory.read_inventory(directory)
    entries = []
    for year, filename in centros_trabajo.EDITIONS.items():
        frame = centros_trabajo.read_catalogue(directory / filename, year)
        entries.append(frame.reindex(columns=["catalogue_year", "cv_cct", *CATALOGUE]))
    return reports.merge(
        pd.concat(entries),
        on=["catalogue_year", "cv_cct"],
        how="left",
        validate="many_to_one",
    )


def _digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def freeze(directory: Path, output: Path) -> None:
    inputs = inventory.source_digests(directory / "sep")
    reports = _paired(directory / "sep")
    results = []
    cases = []
    for edition, archive in denue.ARCHIVES.items():
        inputs[str(archive)] = _digest(directory / "denue" / archive)
        sector = denue.read_sector(directory / "denue", edition)
        choices, candidates = predict(reports, sector, edition)
        results.append(choices)
        cases.append(candidates)
    output.mkdir(parents=True, exist_ok=True)
    files = {}
    for name, tables in (("predictions.csv", results), ("candidates.csv", cases)):
        pd.concat(tables).to_csv(output / name, index=False, lineterminator="\n")
        files[name] = _digest(output / name)
    modules = [
        Path(__file__),
        *(Path(m.__file__) for m in (inventory, denue, centros_trabajo, formato_911)),
    ]
    revision = {
        "source_sha256": inputs,
        "rules_sha256": {p.name: _digest(p) for p in modules},
        "output_sha256": files,
    }
    (output / "predictions.json").write_text(
        json.dumps(revision, indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    freeze(Path("data/input"), Path(sys.argv[1]))
