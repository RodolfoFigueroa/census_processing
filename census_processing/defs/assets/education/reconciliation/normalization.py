"""School designations and evidence for comparing two original labels."""

import re
import unicodedata

ABBREVIATIONS = {
    "ESC": "ESCUELA",
    "PRIM": "PRIMARIA",
    "SEC": "SECUNDARIA",
    "TEC": "TECNICA",
    "INST": "INSTITUTO",
    "FCO": "FRANCISCO",
    "GRAL": "GENERAL",
    "PROFR": "PROFESOR",
    "PROFRA": "PROFESORA",
    "LIC": "LICENCIADO",
}
ROMAN: dict[str, str] = {
    numeral: str(number)
    for number, numeral in enumerate(
        ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X"], 1
    )
}
MISSING = {
    "",
    "SIN NOMBRE",
    "SIN DATOS",
    "NO DISPONIBLE",
    "NO ESPECIFICADO",
    "N A",
    "NA",
    "DESCONOCIDO",
    "NINGUNO",
    "NINGUNA",
}
LEVELS = {"PREESCOLAR", "PRIMARIA", "SECUNDARIA"}
QUALIFIERS = {
    "ESTATAL",
    "TECNICA",
    "FEDERAL",
    "FEDERALIZADA",
    "GENERAL",
    "TELESECUNDARIA",
}
PREFIXES = LEVELS | {
    "ESCUELA",
    "COLEGIO",
    "INSTITUTO",
    "PLANTEL",
    "CENTRO",
    "EDUCACION",
    "EDUCATIVO",
}
DESCRIPTORS = {"BILINGUE", "PARTICULAR", "PUBLICA", "DE", "DEL", "LA", "LOS", "LAS"}
EQUIVALENT = {
    "normalized",
    "abbreviation",
    "numbered",
    "prefix",
    "descriptor",
    "shortened",
    "spelling",
}
INCOMPLETE = {"missing", "generic", "incomplete"}


def normalized(value: object) -> str:
    """Fold a nullable prepared text field, including pandas missing values."""
    if not isinstance(value, str):
        return ""
    decomposed = unicodedata.normalize("NFKD", value.upper())
    plain = "".join(char for char in decomposed if not unicodedata.combining(char))
    return " ".join(re.findall(r"[A-Z0-9]+", plain))


def school_name(value: object) -> str:
    """Preserve level, type and initials. Only a final numeral denotes a campus."""
    name = normalized(value)
    if name in MISSING:
        return ""
    name = re.sub(r"\bJARDIN DE NINOS\b", "PREESCOLAR", name)
    name = re.sub(r"\b(?:NO|N|NUM|NUMERO) *(?=[0-9])", "", name)
    words = [ABBREVIATIONS.get(word, word) for word in name.split()]
    if len(words) > 1 and words[-1] in ROMAN:
        words[-1] = ROMAN[words[-1]]
    return " ".join(str(int(w)) if w.isdigit() else w for w in words)


def _one_edit(first: str, second: str) -> bool:
    """One insertion, deletion, substitution or adjacent transposition."""
    short, long = sorted((first, second), key=len)
    if len(short) < 4 or not (short.isalpha() and long.isalpha()):
        return False
    for i in range(len(short)):
        if short[i] != long[i]:
            return (
                short[i:] == long[i + 1 :]
                or short[i + 1 :] == long[i + 1 :]
                or (
                    short[i : i + 2] == long[i : i + 2][::-1]
                    and short[i + 2 :] == long[i + 2 :]
                )
            )
    return len(long) == len(short) + 1


def _distinctive(words: list[str]) -> list[str]:
    return [word for word in words if word not in PREFIXES and word not in DESCRIPTORS]


def _spelling_change(first: list[str], second: list[str]) -> bool:
    if len(first) != len(second):
        return False
    changes = [(a, b) for a, b in zip(first, second, strict=True) if a != b]
    return len(changes) == 1 and _one_edit(*changes[0])


def _variation(first: list[str], second: list[str]) -> str:
    if len(first) != len(second):
        short, long = sorted((first, second), key=len)
        remaining = iter(long)
        if all(word in remaining for word in short):
            if any(
                word.isdigit() or word in QUALIFIERS for word in set(long) - set(short)
            ):
                return "incomplete"
            return "shortened"
        # Conflicting qualifiers were already rejected. A missing one still
        # limits the evidence even when the rest agrees after one edit.
        unqualified = [word for word in long if word not in QUALIFIERS]
        if _spelling_change(short, unqualified):
            return "incomplete"
    elif _spelling_change(first, second):
        return "spelling"
    return "alias_review"


def _check_designations(first: list[str], second: list[str]) -> str | None:
    if not first or not second:
        return "missing"
    for kind, terms in [("level", LEVELS), ("qualifier", QUALIFIERS)]:
        left, right = terms.intersection(first), terms.intersection(second)
        if left and right and left != right:
            return f"{kind}_conflict"
    numbers = [list(filter(str.isdigit, words)) for words in (first, second)]
    if all(numbers) and numbers[0] != numbers[1]:
        return "number_conflict"
    for words in (_distinctive(first), _distinctive(second)):
        if not words or QUALIFIERS.issuperset(words):
            return "generic"
        if all(word.isdigit() or len(word) == 1 for word in words):
            return "incomplete"
    return None


def compare_names(left: object, right: object, *, same_service: bool) -> str:
    """Explain agreement or disagreement. Shortening and typos need CCT and level."""
    first, second = school_name(left).split(), school_name(right).split()
    if reason := _check_designations(first, second):
        return reason
    if first == second:
        if normalized(left) == normalized(right):
            return "normalized"
        return "numbered" if any(word.isdigit() for word in first) else "abbreviation"
    a, b = _distinctive(first), _distinctive(second)
    if a == b:
        return (
            "descriptor"
            if DESCRIPTORS.intersection(first) != DESCRIPTORS.intersection(second)
            else "prefix"
        )
    if "".join(a) == "".join(b):
        return "normalized"
    return _variation(a, b) if same_service else "alias_review"
