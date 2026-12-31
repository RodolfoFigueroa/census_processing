# Reproducing the manzana imputation review

**31 December 2026.** This is the verification record for the [methods assessment](assessment.md). It describes exploratory tests of aggregate predictions. No candidate has been adopted. All results are for the local census CSV editions. No estimates were written to any statistical product.

## Reproduction

Run from the repository root with the existing local environment. The [audit](audit.py) uses only the Python standard library. The [tests](../../tests/test_manzana_audit.py) use the project's pytest installation. No database, application import, remote storage, random sampling or fitting service is involved.

```sh
uv run --offline --no-sync python -B -m research.manzana_imputation.audit > /tmp/manzana-audit.json
cmp research/manzana_imputation/results.json /tmp/manzana-audit.json
uv run --offline --no-sync pytest -q --doctest-modules research/manzana_imputation tests/test_manzana_audit.py
```

- The reference run used Linux, CPython 3.11.15, four worker processes and the source layouts at repository base `d81ef72bef3e6dc041bc7146637cfc8dba77071c`. That base predates the research files. Use the accompanying script and results together.
- [Input manifest](../../config/inputs.toml) entries for census 2010 and 2020 identify the archive patterns. Supply the 32 ZIPs per year under `data/input/{year}/census/`. The reader selects the named CSV member explicitly, excluding change logs. It uses UTF-8 with optional BOM except for Jalisco 2020 (Latin-1). See [archive and read functions](audit.py).
- [Results](results.json) include SHA-256 of each ZIP under `year → zip_sha256 → state`, input counts, all scores and per-state sample sizes and mean absolute errors. The snapshot SHA-256 is `c7397ed2b366cfc14ac94c7697d98fb34c53a0a0ea791ed7f899cdd56c4ebc05`. The script SHA-256 is `bf9238626af9766477b53e7722de1ba028d091ce5e0ce0f26cfc9bae9abff098`.
- If a comparison differs, compare ZIP hashes first. Repackaging can change a ZIP hash. Compare the actual member and data dictionary before attributing differences to a model. In the state 14 archive for 2020, see `bitacora_cambios_ageb_urbana_14_cpyv2020.csv` alongside the data CSV. Keep results for distinct releases separate.
- The source uses literal strings for geographic codes, including leading zeros. Keys are unique within each selected file. The first 13 characters identify the AGEB and the first nine the locality. An AGEB row ends in `000` and a locality row has both AGEB and block codes zero. Municipality and state totals are excluded. The script rejects duplicate keys, orphan blocks, unrecognized markers in the selected fields and impossible residuals in the within-AGEB split.
- The tests compare the conditional formula against explicit enumeration, exercise constrained totals, check geography and marker selection, verify locality exclusion and cover the numerical example. They establish implementation properties. They cannot establish the validity of a model for hidden data.

## Input checks

| Check | 2010 | 2020 |
| --- | ---: | ---: |
| Block rows | 1,376,969 | 1,611,448 |
| AGEBs with blocks / AGEB rows | 56,193 / 56,193 | 64,312 / 64,313 |
| AGEBs with a population sum discrepancy among those with blocks | 0 | 22 |
| Positive reported occupied dwelling counts (`tvivhab`) | 0 | 1,443,948 |
| Blocks reporting one or two occupied dwellings | 0 | 137,724 |
| Of those, both targets marked `*` | 0 | 137,724 |
| Complete block rows for the age identity / contradictions | 815,341 / 0 | 892,417 / 0 |
| Age target marked `*` with all operands / deduced outside 1–2 | 87,828 / 0 | 129,529 / 0 |

A zero in the occupied-dwelling rows above describes the number of reports meeting that condition. It gives no evidence that positive household counts did not exist. The [source discussion](assessment.md#verify-the-reporting-regime-by-release) explains the discrepancy.

- **Age** means `p_6a11`, children aged 6–11. Candidate exposure is `p_3ymas`, people aged at least three. The arithmetic check is `p_6a11 = p_3ymas − p_3a5 − p_12ymas`.
- **Nonattendance** means `p6a11_noa`, children aged 6–11 who do not attend school. Candidate exposure is `p_6a11`. See the accompanying census dictionaries, variables 25 and 86 in 2010 and 25 and 96 in 2020.
- In AGEBs with a numeric parent and every target block numeric, the sum matched in every comparison. For age there were 9,370 such AGEBs in 2010 and 9,901 in 2020. For nonattendance there were 8,122 and 9,142. This agreement is evidence about fully observed areas.

### Which missing counts enter the tests?

Use an AGEB with one or more stars, a numeric total and all other target values numeric. Subtract the numeric block contributions from the AGEB total to form residual `R`. Under the hypothesis that each of `m` stars can be only one or two, it must be true that `m ≤ R ≤ 2m`.

The **screen** additionally requires block population to sum to the AGEB population and every starred target to have a reported exposure of at least three. The latter checks for another observed count that would ordinarily be absent under blanket suppression. It selects a narrow, more observable group. It does not identify every reason for a star.

| Year and target | AGEBs with stars | Numeric total, no other marker | Incompatible with 1–2 before screen | Screened AGEBs | Stars in screened groups / all stars |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2010 age | 46,820 | 43,874 | 10,176 | 9,876 | 35,847 / 308,293 |
| 2020 age | 54,398 | 49,461 | 9,498 | 13,563 | 58,126 / 403,763 |
| 2010 nonattendance | 48,069 | 36,550 | 22,480 | 7,508 | 43,321 / 284,297 |
| 2020 nonattendance | 55,155 | 41,229 | 21,734 | 9,165 | 58,582 / 362,414 |

There were zero residual violations after the screen in all four groups. The script counts these violations before retaining feasible numeric totals. Reconsider the experiment if any appear in another release. Feasibility of the sum is necessary and insufficient for validity of the cell bounds. Only 11.6–16.2% of stars were in the four screened sets. This is a test sample, not an estimate of how many gaps can be resolved.

## Experiments with an available total

Given a collection of `m` gaps, residual `R` and exposures `n_i`, score a subset A while preserving the combined total. Exclude the trivial cases `R = m` or `R = 2m`. All methods keep observed contributions fixed.

1. **Equal** assigns `R/m` to each gap.
2. **Bounded proportional** chooses one multiplier `c` by bisection and assigns `min(2, max(1, c × n_i))` so the sum equals `R`.
3. **Conditional** uses the common-probability binomial model given the combined total and the hypothesized ranges. For each subset, multiply the polynomials `1 + (n_i−1)z` using integer arithmetic. When exactly `k = R−m` cells are twos, the weight for `j` twos in A is the coefficient at `j` for A times the coefficient at `k−j` for its complement. Normalize and take the expected sum for A. The [derivation](assessment.md#why-the-shared-rate-cancels) explains why there is no rate to fit here.

**Paired test.** Sort screened AGEBs by full key within a locality. Pair first with second, third with fourth and so on. Give the methods only the total of the two residuals and their block exposures. Score the first AGEB against its own withheld residual. The other side has equal and opposite error. Pairing by ID does not establish spatial adjacency. The signed error in the JSON is for the first side only.

**Shifted sensitivity check.** Restart each locality at the second AGEB. These comparisons reuse areas from the first test. They show sensitivity to pairing, not independent replications.

**Within-AGEB sensitivity check.** For age only, keep one real AGEB and split starred blocks according to whether the arithmetic identity supplies a reference. Hide the other operands from the estimator. Score the subtotal for the identifiable side. Require both sides and verify feasibility of the complement. This is a selected proxy. In ordinary processing these identifiable cells would have been resolved first.

Values in the next table are **mean absolute error / root mean squared error**, in people per scored subtotal, rounded to three decimals. Each group has equal weight.

| Split | Edition and count | Groups | Equal | Bounded proportional | Conditional |
| --- | --- | ---: | ---: | ---: | ---: |
| Paired | 2010 age | 3,761 | 0.538 / 0.660 | 0.566 / 0.815 | 0.518 / 0.648 |
| Paired | 2020 age | 5,399 | 0.566 / 0.714 | 0.615 / 0.875 | 0.543 / 0.688 |
| Paired | 2010 nonattendance | 2,951 | 0.575 / 0.716 | 0.650 / 0.883 | 0.556 / 0.700 |
| Paired | 2020 nonattendance | 3,721 | 0.615 / 0.776 | 0.752 / 1.035 | 0.616 / 0.786 |
| Shifted | 2010 age | 3,282 | 0.543 / 0.672 | 0.580 / 0.831 | 0.527 / 0.664 |
| Shifted | 2020 age | 4,712 | 0.575 / 0.728 | 0.640 / 0.907 | 0.551 / 0.705 |
| Shifted | 2010 nonattendance | 2,599 | 0.574 / 0.708 | 0.680 / 0.913 | 0.565 / 0.705 |
| Shifted | 2020 nonattendance | 3,307 | 0.626 / 0.791 | 0.736 / 1.012 | 0.616 / 0.790 |
| Within | 2010 age | 4,290 | 0.504 / 0.605 | 0.493 / 0.672 | 0.482 / 0.587 |
| Within | 2020 age | 6,822 | 0.522 / 0.632 | 0.513 / 0.701 | 0.499 / 0.613 |

For the paired comparison the conditional model had lower mean absolute error than equal allocation in 26 of 32 states in 2010 and 29 in 2020 for age. For nonattendance it won in 19 and 15 respectively. In 2020 the nonattendance ranking reversed under shifted pairing. These are descriptive comparisons. We made no significance claim.

## Experiments without a usable AGEB total

The **one** comparator uses one per star. The **midpoint** uses 1.5. The **pooled** comparator uses the rate `p = (sum of targets + 0.5) / (sum of exposures + 1)` in all AGEBs of the same state and year outside the entire target locality with both totals numeric and consistent as a subset. For each star it predicts the binomial mean conditional on support {1, 2}.

```text
1 + (n_i − 1)p / (2(1 − p) + (n_i − 1)p)
```

This is a deliberately simple fixed-rate comparator. It uses observable AGEBs, which may differ systematically from unobservable ones. No hierarchical empirical Bayes model was fit. No exposure is imputed.

**Withheld.** Remove the numeric parent total from the predictor and score each screened AGEB residual. The original parent still defines availability of a reference. Numeric parent groups had about 3.6–4.3 gaps on average for age and 5.8–6.4 for nonattendance. In contrast, among screened AGEBs with a starred parent, one gap accounted for 809/820 and 1,085/1,116 for age and 2,284/3,276 and 2,422/3,334 for nonattendance (2010 and 2020). Treat the two populations separately.

**Locality.** A secondary check uses actual starred AGEBs. Require a numeric locality total, agreement of the summed AGEB populations and only numeric or starred AGEB counts. Every starred AGEB must contain exactly one target star with numeric exposure ≥3, all its other target counts zero and consistent block population. Withhold the locality total. Score the sum of predictions for all such gaps in that locality against the published locality count minus all numeric AGEB counts. There were zero violations of the hypothesized aggregate bounds in this set. Complete locality comparisons with matching population also had no discrepancies (3,254 and 3,608 for age, 1,733 and 2,193 for nonattendance). A locality subtotal is still a constrained reference, and some cases would become arithmetic deductions if the locality total were used.

| Test | Edition and count | Groups | One | Midpoint | Pooled |
| --- | --- | ---: | ---: | ---: | ---: |
| Withheld | 2010 age | 9,876 | 2.032 / 2.853 | 0.756 / 1.000 | 0.788 / 1.090 |
| Withheld | 2020 age | 13,563 | 2.326 / 3.230 | 0.801 / 1.075 | 0.851 / 1.204 |
| Withheld | 2010 nonattendance | 7,508 | 1.278 / 1.882 | 1.685 / 2.081 | 0.806 / 1.079 |
| Withheld | 2020 nonattendance | 9,165 | 1.618 / 2.358 | 1.696 / 2.138 | 0.896 / 1.209 |
| Locality | 2010 age | 249 | 0.590 / 0.824 | 0.524 / 0.562 | 0.517 / 0.561 |
| Locality | 2020 age | 217 | 0.594 / 0.806 | 0.484 / 0.519 | 0.477 / 0.510 |
| Locality | 2010 nonattendance | 220 | 0.255 / 0.522 | 0.530 / 0.571 | 0.332 / 0.458 |
| Locality | 2020 nonattendance | 194 | 0.263 / 0.532 | 0.557 / 0.594 | 0.353 / 0.462 |

All signed errors are prediction minus reference. The JSON also supplies the nearest-rank 95th percentile of absolute error and state-specific mean absolute errors. The locality groups are small and unevenly distributed across states. No uncertainty interval has been validated. The internal split, locality test and constant-one comparator were added after the main comparisons as sensitivity checks. A future adoption test needs untouched evaluation data.

These experiments deliberately use a limited set of constraints to compare methods. They do not exhaust cross-product matching, sex breakdowns or all possible arithmetic first. They measure performance on an allocation problem and the consequences of selecting a reference. End-to-end performance after all deterministic rules remains untested. These results cannot establish accuracy for a specific school's catchment, a block with unknown population at risk, whole-block suppression, other indicators or SCINCE.
