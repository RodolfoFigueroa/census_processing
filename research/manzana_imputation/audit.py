"""Offline stress test of two count indicators. Prints aggregate results only."""

import csv
import hashlib
import json
import sys
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from io import TextIOWrapper
from itertools import pairwise
from math import ceil, fsum, sqrt
from pathlib import Path
from typing import NamedTuple
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[2] / "data/input"
INDICATORS = {"p_6a11": ("age6", "age3"), "p6a11_noa": ("absent", "age6")}
Errors = dict[str, list[float]]
Examination = dict[str, tuple[Counter[str], dict[str, Errors]]]


class Row(NamedTuple):
    population: int
    age3: str
    age6: str
    absent: str
    occupied: str
    age3to5: str
    age12: str

    def inferred_age6(self) -> int | None:
        if self.age3.isdigit() and self.age3to5.isdigit() and self.age12.isdigit():
            return int(self.age3) - int(self.age3to5) - int(self.age12)
        return None


@dataclass(frozen=True)
class Group:
    key: str
    sizes: tuple[int, ...]
    residual: int


def archive(year: int, state: str) -> tuple[Path, str]:
    if year == 2010:
        name = f"resageburb_{state}_2010_csv.zip"
        base = f"resultados_ageb_urbana_{state}_cpv2010"
        member = f"{base}/conjunto_de_datos/{base}.csv"
    else:
        name = f"ageb_mza_urbana_{state}_cpv2020_csv.zip"
        member = (
            f"ageb_mza_urbana_{state}_cpv2020/conjunto_de_datos/"
            f"conjunto_de_datos_ageb_urbana_{state}_cpv2020.csv"
        )
    return ROOT / str(year) / "census" / name, member


def read(
    year: int, state: str
) -> tuple[str, dict[str, Row], dict[str, list[Row]], dict[str, Row]]:
    path, member = archive(year, state)
    encoding = "latin1" if (year, state) == (2020, "14") else "utf-8-sig"
    parents: dict[str, Row] = {}
    localities: dict[str, Row] = {}
    blocks: dict[str, list[Row]] = defaultdict(list)
    seen: set[str] = set()
    with ZipFile(path) as bundle, bundle.open(member) as raw:
        reader = csv.reader(TextIOWrapper(raw, encoding=encoding, newline=""))
        header = [c.lower() for c in next(reader)]
        indices = [
            header.index(c)
            for c in (
                "entidad",
                "mun",
                "loc",
                "ageb",
                "mza",
                "pobtot",
                "p_3ymas",
                "p_6a11",
                "p6a11_noa",
                "tvivhab",
                "p_3a5",
                "p_12ymas",
            )
        ]
        for line in reader:
            (
                ent,
                mun,
                loc,
                ageb,
                mza,
                pop,
                age3,
                age6,
                absent,
                occupied,
                young,
                older,
            ) = (line[i] for i in indices)
            if loc == "0000":
                continue
            key = ent + mun + loc + ageb
            if ent != state or len(key + mza) != 16 or key + mza in seen:
                raise ValueError(key + mza)
            seen.add(key + mza)
            for value in (age3, age6, absent, occupied, young, older):
                if value not in {"*", "N/A", "N/D"} and not value.isdigit():
                    raise ValueError(value)
            row = Row(int(pop), age3, age6, absent, occupied, young, older)
            if ageb == "0000":
                localities[key[:9]] = row
            elif mza == "000":
                parents[key] = row
            else:
                blocks[key].append(row)
    if blocks.keys() - parents.keys():
        message = "Missing AGEB"
        raise ValueError(message)
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return digest, parents, blocks, localities


def check_inputs(blocks: dict[str, list[Row]]) -> Counter[str]:
    counts: Counter[str] = Counter()
    for rows in blocks.values():
        for row in rows:
            small = row.occupied in {"1", "2"}
            counts["one_two_occupied"] += int(small)
            counts["both_targets_star_in_small"] += int(
                small and row.age6 == row.absent == "*"
            )
            counts["occupied_positive"] += int(
                row.occupied.isdigit() and int(row.occupied) > 0
            )
            inferred = row.inferred_age6()
            if inferred is not None and row.age6.isdigit():
                counts["age_identity_observed"] += 1
                counts["age_identity_mismatch"] += int(inferred != int(row.age6))
            if inferred is not None and row.age6 == "*":
                counts["age_identity_star"] += 1
                counts["age_identity_outside_1_2"] += int(inferred not in {1, 2})
    return counts


def eligible(
    parents: dict[str, Row],
    blocks: dict[str, list[Row]],
    indicator: str,
    counts: Counter[str],
) -> list[Group]:
    target, exposure = INDICATORS[indicator]
    groups = []
    for key, rows in blocks.items():
        parent = parents[key]
        y = getattr(parent, target)
        values = [getattr(row, target) for row in rows]
        masked = values.count("*")
        counts["stars"] += masked
        counts["blocks"] += len(rows)
        aligned = sum(row.population for row in rows) == parent.population
        counts["population_mismatch"] += int(not aligned)
        known = sum(int(v) for v in values if v.isdigit())
        if masked == 0:
            if all(v.isdigit() for v in values) and y.isdigit():
                counts["complete"] += 1
                counts["complete_mismatch"] += int(int(y) != known)
            continue
        counts["areas_with_stars"] += 1
        sizes = [getattr(row, exposure) for row in rows if getattr(row, target) == "*"]
        screened = aligned and all(v.isdigit() and int(v) >= 3 for v in sizes)
        mixed = any(v != "*" and not v.isdigit() for v in values)
        if not y.isdigit():
            counts["parent_unavailable"] += 1
            counts["parent_star"] += int(y == "*")
            if screened and not mixed and y == "*":
                counts["screened_parent_star"] += 1
                counts["screened_parent_star_one_gap"] += int(masked == 1)
                counts["screened_parent_star_incompatible"] += int(known + masked > 2)
            continue
        if mixed:
            counts["other_markers"] += 1
            continue
        residual = int(y) - known
        counts["numeric_parent_only_stars"] += 1
        incompatible = residual < masked or residual > 2 * masked
        counts["incompatible_1_2"] += int(incompatible)
        if not screened:
            continue
        counts["screened_areas"] += 1
        counts["screened_incompatible"] += int(incompatible)
        if not incompatible:
            groups.append(Group(key, tuple(map(int, sizes)), residual))
            counts["eligible_stars"] += masked
    return sorted(groups, key=lambda g: g.key)


def coefficients(sizes: tuple[int, ...]) -> list[int]:
    """Relative mass by number of cells taking value two, assuming common odds."""
    weights = [1]
    for n in sizes:
        weights.append(0)
        for i in range(len(weights) - 1, 0, -1):
            weights[i] += weights[i - 1] * (n - 1)
    return weights


def conditioned(a: tuple[int, ...], b: tuple[int, ...], extra: int) -> float:
    """Expected sum in group A given that 'extra' cells are twos.

    >>> conditioned((6,), (16,), 1)
    1.25
    >>> conditioned((6,), (16,), 0), conditioned((6,), (16,), 2)
    (1.0, 2.0)
    >>> conditioned((5,5), (5,5), 1)
    2.5
    """
    wa, wb = coefficients(a), coefficients(b)
    weights = {
        i: wa[i] * wb[extra - i]
        for i in range(max(0, extra - len(b)), min(len(a), extra) + 1)
    }
    return len(a) + sum(i * w for i, w in weights.items()) / sum(weights.values())


def proportional(a: tuple[int, ...], b: tuple[int, ...], total: int) -> float:
    """Scale exposures to the given total with each fitted count in [1,2].

    >>> round(proportional((6,), (16,), 3), 8)
    1.0
    """
    lo, hi = 0.0, 2.0 / min(a + b)
    for _ in range(55):
        scale = (lo + hi) / 2
        if fsum(min(2, max(1, scale * n)) for n in a + b) < total:
            lo = scale
        else:
            hi = scale
    return fsum(min(2, max(1, hi * n)) for n in a)


def single_gap(rows: list[Row], population: int, indicator: str) -> int | None:
    """Return the exposure if there is one star and every other child reports zero."""
    target, exposure = INDICATORS[indicator]
    unknown = [getattr(r, exposure) for r in rows if getattr(r, target) == "*"]
    if len(unknown) != 1 or not unknown[0].isdigit() or int(unknown[0]) < 3:
        return None
    if any(getattr(r, target) not in {"*", "0"} for r in rows):
        return None
    if sum(r.population for r in rows) != population:
        return None
    return int(unknown[0])


def locality_groups(
    parents: dict[str, Row],
    blocks: dict[str, list[Row]],
    localities: dict[str, Row],
    indicator: str,
    counts: Counter[str],
) -> list[Group]:
    """Score true starred parents only in aggregate against a held-out locality."""
    target, _ = INDICATORS[indicator]
    members: dict[str, list[str]] = defaultdict(list)
    for key in parents:
        members[key[:9]].append(key)
    groups = []
    for loc, keys in members.items():
        if (
            loc not in localities
            or sum(parents[k].population for k in keys) != localities[loc].population
        ):
            continue
        y = getattr(localities[loc], target)
        if not y.isdigit():
            continue
        values = [getattr(parents[k], target) for k in keys]
        if all(v.isdigit() for v in values):
            counts["locality_complete"] += 1
            counts["locality_mismatch"] += int(sum(map(int, values)) != int(y))
            continue
        if any(not v.isdigit() and v != "*" for v in values):
            continue
        sizes = []
        for k in keys:
            if getattr(parents[k], target) != "*":
                continue
            n = single_gap(blocks.get(k, []), parents[k].population, indicator)
            if n is None:
                break
            sizes.append(n)
        else:
            residual = int(y) - sum(int(v) for v in values if v.isdigit())
            counts["locality_test_stars"] += len(sizes)
            counts["locality_incompatible"] += int(
                not len(sizes) <= residual <= 2 * len(sizes)
            )
            groups.append(Group(loc, tuple(sizes), residual))
    return groups


def no_total(
    groups: list[Group], parents: dict[str, Row], indicator: str
) -> dict[str, list[float]]:
    """Hide the target AGEB total. Use other localities' observed AGEB totals."""
    cases: Counter[str] = Counter()
    population: Counter[str] = Counter()
    target, exposure = INDICATORS[indicator]
    for key, parent in parents.items():
        y, n = getattr(parent, target), getattr(parent, exposure)
        if y.isdigit() and n.isdigit() and 0 <= int(y) <= int(n):
            cases[key[:9]] += int(y)
            population[key[:9]] += int(n)
    successes, trials = cases.total(), population.total()
    errors: dict[str, list[float]] = defaultdict(list)
    for group in groups:
        loc = group.key[:9]
        if trials <= population[loc]:
            continue
        rate = (successes - cases[loc] + 0.5) / (trials - population[loc] + 1)
        estimate = fsum(
            1 + (n - 1) * rate / (2 * (1 - rate) + (n - 1) * rate) for n in group.sizes
        )
        errors["one"].append(len(group.sizes) - group.residual)
        errors["midpoint"].append(1.5 * len(group.sizes) - group.residual)
        errors["pooled"].append(estimate - group.residual)
    return errors


def score_split(errors: Errors, g: Group, h: Group) -> None:
    """Score only the first subset. The second has exactly the opposite error."""
    a, b = g.sizes, h.sizes
    total = g.residual + h.residual
    extra = total - len(a + b)
    if extra in {0, len(a + b)}:
        return
    errors["equal"].append(total * len(a) / len(a + b) - g.residual)
    errors["bounded_proportional"].append(proportional(a, b, total) - g.residual)
    errors["conditional"].append(conditioned(a, b, extra) - g.residual)


def internal_split(groups: list[Group], blocks: dict[str, list[Row]]) -> Errors:
    """Hide the age identity and score the subtotal it gives for part of a real AGEB."""
    errors: Errors = defaultdict(list)
    for g in groups:
        a, b = [], []
        total = 0
        for row in blocks[g.key]:
            if row.age6 != "*":
                continue
            value = row.inferred_age6()
            if value is None:
                b.append(int(row.age3))
            else:
                a.append(int(row.age3))
                total += value
        if not len(b) <= g.residual - total <= 2 * len(b):
            raise ValueError(g.key)
        if a and b:
            score_split(
                errors,
                Group(g.key, tuple(a), total),
                Group(g.key, tuple(b), g.residual - total),
            )
    return errors


def paired(groups: list[Group], offset: int) -> dict[str, list[float]]:
    """Pair sorted eligible AGEBs within a locality, hiding both original totals."""
    errors: dict[str, list[float]] = defaultdict(list)
    pos = 0
    for g, h in pairwise(groups):
        if g.key[:9] != h.key[:9]:
            pos = 0
            continue
        pos += 1
        if pos % 2 == offset:
            continue
        score_split(errors, g, h)
    return errors


def examine(year: int, state: str) -> tuple[str, Examination, Counter[str]]:
    digest, parents, blocks, localities = read(year, state)
    results: Examination = {}
    for indicator in INDICATORS:
        counts: Counter[str] = Counter(
            areas=len(parents), areas_with_blocks=len(blocks)
        )
        groups = eligible(parents, blocks, indicator, counts)
        hidden = locality_groups(parents, blocks, localities, indicator, counts)
        results[indicator] = (
            counts,
            {
                "withheld": no_total(groups, parents, indicator),
                "locality": no_total(hidden, parents, indicator),
                "paired": paired(groups, 0),
                "shifted": paired(groups, 1),
            },
        )
        if indicator == "p_6a11":
            results[indicator][1]["within"] = internal_split(groups, blocks)
    return digest, results, check_inputs(blocks)


def scores(errors: list[float]) -> dict[str, float]:
    n = len(errors)
    return {
        "n": n,
        "mae": round(fsum(map(abs, errors)) / n, 6),
        "rmse": round(sqrt(fsum(x * x for x in errors) / n), 6),
        "p95_absolute": round(sorted(map(abs, errors))[ceil(0.95 * n) - 1], 6),
        "mean_error": round(fsum(errors) / n, 6),
    }


def main() -> None:
    results = {}
    with ProcessPoolExecutor(max_workers=4) as workers:
        for year in (2010, 2020):
            states = [f"{i:02}" for i in range(1, 33)]
            rows = list(workers.map(examine, [year] * 32, states))
            inputs: Counter[str] = Counter()
            for _, _, checks in rows:
                inputs.update(checks)
            edition: dict[str, object] = {
                "zip_sha256": dict(zip(states, [row[0] for row in rows], strict=True)),
                "inputs": dict(inputs),
            }
            for indicator in INDICATORS:
                totals: Counter[str] = Counter()
                experiments = defaultdict(lambda: defaultdict(list))
                state_mae = defaultdict(dict)
                for state, (_, obs, _) in zip(states, rows, strict=True):
                    counters, methods = obs[indicator]
                    totals.update(counters)
                    for test, models in methods.items():
                        for name, errors in models.items():
                            experiments[test][name].extend(errors)
                        if models:
                            state_mae[test][state] = {
                                "n": len(next(iter(models.values()))),
                                **{k: scores(v)["mae"] for k, v in models.items()},
                            }
                edition[indicator] = {
                    "counts": dict(totals),
                    "scores": {
                        k: {m: scores(v) for m, v in d.items()}
                        for k, d in experiments.items()
                    },
                    "state_mae": dict(state_mae),
                }
            results[year] = edition
    sys.stdout.write(
        json.dumps(results, indent=2, sort_keys=True, allow_nan=False) + "\n"
    )


if __name__ == "__main__":
    main()
