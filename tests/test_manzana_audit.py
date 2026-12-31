"""Small synthetic checks of the offline research calculations."""

from collections import Counter
from itertools import product
from math import comb, isclose, prod

from research.manzana_imputation import audit


def test_conditional_means_against_exhaustive_enumeration() -> None:
    sizes = (3, 4, 7, 12, 21)
    for twos in range(6):
        weighted_total = mass = 0
        for values in product((1, 2), repeat=len(sizes)):
            if values.count(2) != twos:
                continue
            w = prod(comb(n, y) for n, y in zip(sizes, values, strict=True))
            mass += w
            weighted_total += w * sum(values[:2])
        a = audit.conditioned(sizes[:2], sizes[2:], twos)
        b = audit.conditioned(sizes[2:], sizes[:2], twos)
        assert isclose(a, weighted_total / mass)
        assert isclose(a + b, len(sizes) + twos)


def test_bounded_proportional_honors_residual() -> None:
    for total in range(4, 9):
        a = audit.proportional((3, 7), (20, 300), total)
        b = audit.proportional((20, 300), (3, 7), total)
        assert 2 <= a <= 4
        assert 2 <= b <= 4
        assert isclose(a + b, total)


def test_eligibility_counts_all_markers_but_skips_missing_inputs() -> None:
    block = audit.Row(9, "6", "*", "*", "3", "3", "*")
    parent = audit.Row(18, "12", "3", "*", "6", "6", "3")
    parents = {
        "a": parent,
        "b": parent,
        "c": parent._replace(age6="*"),
        "d": parent,
        "e": parent,
    }
    children = {
        "a": [block, block],
        "b": [block, block._replace(age3="*")],
        "c": [block, block],
        "d": [block, block._replace(age6="N/D")],
        "e": [block, block._replace(population=7)],
    }
    counts: Counter[str] = Counter()
    assert audit.eligible(parents, children, "p_6a11", counts) == [
        audit.Group("a", (6, 6), 3)
    ]
    assert counts["stars"] == 9
    assert counts["parent_unavailable"] == 1
    assert counts["other_markers"] == 1
    assert counts["population_mismatch"] == 1


def test_withheld_predictions_do_not_depend_on_locality_totals() -> None:
    group = audit.Group("0100100010001", (6, 16), 3)
    parent = audit.Row(100, "80", "20", "3", "15", "20", "40")
    parents = {group.key: parent, "0100100010002": parent, "0100100020001": parent}
    before = audit.no_total([group], parents, "p_6a11")
    for key in (group.key, "0100100010002"):
        parents[key] = parent._replace(age6="50")
    assert audit.no_total([group], parents, "p_6a11") == before
    parents["0100100020001"] = parent._replace(age6="50")
    assert audit.no_total([group], parents, "p_6a11")["pooled"] != before["pooled"]


def test_pair_order_skips_singletons_and_resets_by_locality() -> None:
    groups = [
        audit.Group(f"01001{loc:04}{i:04}", (6,), 1 + i % 2)
        for loc, size in enumerate((1, 3, 2, 4), start=1)
        for i in range(size)
    ]
    assert audit.paired(groups, 0)["equal"] == [0.5] * 4
    assert audit.paired(groups, 1)["equal"] == [-0.5] * 2


def test_within_target_comes_from_hidden_age_identity() -> None:
    first = audit.Row(6, "6", "*", "*", "3", "0", "5")
    second = audit.Row(16, "16", "*", "*", "4", "*", "*")
    errors = audit.internal_split(
        [audit.Group("a", (6, 16), 3)], {"a": [first, second]}
    )
    assert errors["conditional"] == [0.25]
    assert errors["equal"] == [0.5]


def test_real_parent_stars_require_usable_siblings_and_matching_population() -> None:
    indicator = "p_6a11"
    block = audit.Row(8, "6", "*", "*", "3", "*", "*")
    base = "010010001"
    other = block._replace(age6="4")
    parents = {base + "0001": block, base + "0002": other}
    children = {base + "0001": [block], base + "0002": [other]}
    localities = {base: block._replace(population=16, age6="6")}
    counts: Counter[str] = Counter()
    groups = audit.locality_groups(parents, children, localities, indicator, counts)
    assert groups == [audit.Group(base, (6,), 2)]
    assert counts["locality_test_stars"] == 1
    children[base + "0001"] = [block, block]
    assert not audit.locality_groups(parents, children, localities, indicator, counts)
    assert audit.single_gap([block, block._replace(age6="N/A")], 16, indicator) is None
    assert audit.single_gap([block, block._replace(age6="0")], 16, indicator) == 6
