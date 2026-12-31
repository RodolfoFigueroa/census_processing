# How much can we trust imputed manzana counts?

**Methods review · 31 December 2026 · Recommendation for discussion**

**Keep statistical filling off by default.** Start with reported values, verified correspondences and unique mathematical deductions. For the remaining gaps, calculate what the evidence allows a group of blocks to contain. A school catchment can have a dependable total even when some of its individual block counts are unknowable.

There is enough evidence to **evaluate a simple conditional count model for selected age counts**. There is insufficient evidence to adopt one estimator across indicators, to fit an automatic geographic hierarchy or to publish point estimates whenever an AGEB total is absent. None of the statistical candidates has passed an independent catchment-level evaluation.

This review concerns internal analyses of groups of urban blocks. It records recommendations, with no change to the estimation pipeline. The [audit protocol and tables](verification.md), [executable analysis](audit.py), [aggregate results and input hashes](results.json) and [independent calculation tests](../../tests/test_manzana_audit.py) accompany it.

## What changed the recommendation

1. **The marker alone does not tell us the range.** In the 2020 files, assuming every `*` means one or two children makes 21,734 of 41,229 otherwise comparable AGEB totals for nonattendance impossible to reconcile. A stricter screen eliminated these contradictions, but covered only 16.2% of the marked cells. A consistent sum can still hide wrong individual ranges.
2. **An exact total removes some of the proposed model's leverage.** When every block in an AGEB has the same probability, conditioning on the total cancels that probability. Smoothing a single AGEB rate cannot improve that allocation. Variation between blocks, or additional constraints, can.
3. **The result depends on the indicator.** For children aged 6–11, a conditional model modestly outperformed an equal split in both editions. For school nonattendance, the ranking changed with the year and the pairing of areas. Without a total, borrowing a rate from other localities helped nonattendance and hurt age counts in the main test.
4. **A reconstruction test is easier than the intended use.** We lack independent block-level reference values for genuinely unresolved cells. A test using published totals that we temporarily hide selects a different population from the AGEBs whose totals INEGI actually withheld. We measured that difference directly.

### Quantitative evidence

The audit read 32 census archives per edition, covering 1,376,969 blocks in 2010 and 1,611,448 in 2020. It tested two related counts. The table shows mean absolute error in people per scored group. Lower is better. These are selected comparisons, with no claim of nationwide prediction accuracy.

| Test and count | 2010 comparison → candidate | 2020 comparison → candidate |
| --- | ---: | ---: |
| Within one AGEB, age subtotal identified from withheld arithmetic. Equal → conditional | 0.504 → 0.482 | 0.522 → 0.499 |
| Paired AGEBs, age count. Equal → conditional | 0.538 → 0.518 | 0.566 → 0.543 |
| Paired AGEBs, nonattendance. Equal → conditional | 0.575 → 0.556 | 0.615 → 0.616 |
| Hidden numeric AGEB total, age count. Midpoint → pooled rate | 0.756 → 0.788 | 0.801 → 0.851 |
| Hidden numeric AGEB total, nonattendance. Midpoint → pooled rate | 1.685 → 0.806 | 1.696 → 0.896 |

For the 2020 within-AGEB age comparison the improvement was **0.023 people per scored subtotal**. The small difference makes practical significance important. It does not justify a more complex model by itself.

An additional check used actual starred parents. For 194 selected localities in 2020, assigning one to every eligible missing nonattendance count achieved lower mean absolute error than the pooled rate (0.263 versus 0.353). But it systematically undercounted by 0.263 per locality, versus 0.019 for the pooled rate. The pooled rate had lower root mean squared error. An analyst summing many of these estimates could prefer the less biased method. Choose the loss function before comparing candidates.

## Establish what the data identify

### Verify the reporting regime by release

The [INEGI 2010 descriptor, p. 1](https://www.inegi.org.mx/app/scitel/doc/descriptor/fd_agebmza_urbana.pdf#page=1) and [2020 descriptor, PDF p. 2](https://www.inegi.org.mx/app/scitel/doc/descriptor/fd_agebmza_urbana_cpv2020.pdf#page=2) describe both small counts and broad suppression in blocks with one or two occupied dwellings. They also identify indicators unavailable at block level. A missing theme, an undefined ratio, an unavailable observation and a count constrained to a short range carry different information.

There is a **release discrepancy**. The 2020 descriptor's note 3 identifies indicators 171–177 as omitted at block level. Indicator 171 is `TVIVHAB` (occupied dwellings). The local files contain 1,443,948 positive block values for this field in 2020 and none in 2010. All 137,724 blocks with one or two reported occupied dwellings in 2020 have stars for both tested counts. The 2010 field cannot identify that stratum in the same way. The 2020 Jalisco archive also contains a change log dated 2 April 2025. A census year alone is an inadequate input version.

For each release, keep the source member, original code, scope, type and interpretation. Where documentation and observations disagree, preserve the observed data and withhold the disputed inference until the release is reconciled. Total dwellings include units without occupants. They cannot substitute for occupied dwellings.

The [SCINCE 2010 dictionary, pp. 2–5](https://www.snieg.mx/DocAcervoINN/documentacion/inf_nvo_acervo/SNIDS/CONTEO_POB_VIVIENDA_2010/diccionariodatosscince.pdf#page=5) and [SEDATU's 2020 processing guide, PDF p. 68](https://situ.sedatu.gob.mx/assets/docs/guia-unificando-situ.pdf#page=68) provide leads for interpreting SCINCE codes. The latter is a downstream convention. We have no verified primary codebook establishing identical negative-code semantics for all products, years and measures. The audit covers census CSVs only. Require separate evidence before admitting SCINCE values into an equation. Agreement across two products derived from the same census is a useful consistency check, with limited independence as validation.

### Prefer exact deductions and bounds

For example, the age identity in the [audit](verification.md#input-checks) held on all 1,707,758 fully observed block rows across both years. Where all three operands exist, it gives a unique candidate for 217,357 starred age counts. Confirm definitions and check every other applicable equation first. A unique solution to inconsistent or incorrectly specified accounting rules has no evidentiary value.

For an additive count in one AGEB, subtract fixed contributions from a reliable parent total to obtain the residual `R`. For unresolved blocks in a catchment, sum their valid lower and upper bounds to get `L_in` and `U_in`. Do the same for the remaining blocks. The possible missing contribution inside the catchment is bounded by

```text
lower = max(L_in, R − U_out)
upper = min(U_in, R − L_out)
```

Add the known contribution inside the catchment. Under one equality and independent integer ranges these limits are attainable. With extra equations, compute extrema over the jointly feasible integer assignments or describe the simple interval as an outer bound. Without a usable parent total, retain the justified cell bounds and any other verified constraints. A starred AGEB may itself supply a range. Check higher-level totals when they cover the same population. Never allocate an unexplained geographical discrepancy across blocks.

For example, suppose three counts can each be one or two and together sum to four. A catchment containing two of the blocks has a subtotal of two or three. A decision triggered at four is settled already. If the bounds coincide, the subtotal is exact. If the lower bound exceeds the upper bound, investigate the data or assumptions. This interval expresses logical possibilities, with no assigned probability. It is different from a model prediction interval. See [Imai, Lu and Strauss, §2.1](https://imai.fas.harvard.edu/research/files/ecojss.pdf#page=3) on the information available from margins.

**Architectural consequence.** A table of fractional estimates alone cannot recover these bounds for an arbitrary selection. Retain the applicable constraints, group identifiers and method provenance alongside the analytical inputs. An area calculation can then use the membership of the selected blocks. Summing independent block-level worst cases usually yields unnecessarily wide intervals. Decide the interface before promising query-level uncertainty.

## Assessment of the proposed methods

| Candidate | Recommendation | Reason and conditions |
| --- | --- | --- |
| Equal allocation and bounded proportional allocation | Keep as comparators | They are deterministic and cheap. Proportional allocation performed poorly for the two narrow-range counts. |
| Binomial conditioned on a reliable total and supported ranges | Evaluate first for genuine subsets | It preserves the total, respects integer support and gives fractional means. Test the common-risk assumption and the actual selection of blocks. |
| Interval-censored likelihood | Use only with verified marker semantics | Include the probability of the possible counts. Where different underlying values change the chance of a given marker, model that observation process or abstain. |
| Geographic empirical Bayes | Defer general adoption | Potentially useful without a total or for demonstrably different block risks. No direct test here of a fitted hierarchical model. A common rate cancels in the constrained case. |
| Beta-binomial and Dirichlet-multinomial | Defer | Model extra variation only if the data can estimate it reliably. Independent block-specific rates have different implications from a single shared uncertain rate. |
| Multinomial | Consider for verified partitions | Categories must be disjoint and exhaustive, including documented residual categories. Overlapping health conditions or age bands cannot simply be added. |
| Poisson or negative binomial | Require a separate count problem and evaluation | Suitable candidates for events per exposure without a fixed subset bound. Where a count cannot exceed a known population, an unbounded draw can violate the definition. |
| Spatial smoothing, machine learning or joint national models | Defer | Extra predictors must improve performance in held-out regions. Boundary changes, uneven coverage and spatial leakage can make apparent gains unstable. |
| IPF or raking | Potential calibration tool | Can reconcile chosen margins when feasible. Matching totals gives no guarantee of the correct allocation or a predictive distribution. |

### Why the shared rate cancels

For known integer denominators `n_i`, suppose counts are independent binomials with a common probability `p` before conditioning. Given an exact residual `R`, each feasible allocation has weight proportional to

```text
product of choose(n_i, y_i) over blocks i
```

The factor `p^R × (1−p)^(sum(n_i)−R)` is common to every feasible allocation. Integrating over a prior for that same shared probability also leaves the relative weights unchanged. Different block probabilities introduce relative odds. See [Fog 2008, §2, equations 7–9](https://www.agner.org/random/theory/nchyp2.pdf#page=2). This argument assumes the observed pattern imposes only the stated restrictions.

When each missing count is one or two, exactly `R − number of gaps` cells must take two. The relative weight for block `i` taking two instead of one is `(n_i−1)/2`. For denominators 6 and 16 and a residual of 3, the expected counts are 1.25 and 1.75. Those figures follow from the assumed model. The evidence alone also permits either integer allocation. The audit computes the conditional mean by summing feasible weights exactly before a final division. No sampling or random seed is needed.

### Avoid false precision

- For a suppressed count, use its verified support. For a missing value with no such information, do not invent a narrow interval. For dependent counts, sum probability over jointly feasible assignments. Counting a parent and its contributing cells as independent observations would double-count information. [Qi et al., §2 and §3](https://nejsds.nestat.org/journal/NEJSDS/article/75/read) explain the role of the reporting mechanism and illustrate bias in a different binomial application.
- An estimated population of 6.4 is not a valid number of binomial trials. If age and school attendance are both uncertain, represent feasible integer populations jointly, for example with categories for children aged 6–11 not attending, other children aged 6–11 and everyone else in the specified universe. Propagate uncertainty before taking means. Leave unsupported components null.
- Use equations only where supported. If a verified count is inconsistent with a proposed relationship, retain the report and diagnose the conflict. A solver timeout does not prove infeasibility. If estimating jointly is impractical, leave unresolved cells unfilled.
- Sum expected counts when an additive point estimate is justified. To quantify model uncertainty for a catchment, use the joint distribution or sum each joint draw first, then compute quantiles. Counts linked by a fixed total have dependent errors. For rates and averages, aggregate compatible components before dividing and handle a zero denominator explicitly.

## What the literature can establish

This was a targeted review of Mexican data definitions and local practice, conditional distributions, small-area estimation and studies with observable reference outcomes. I found no external validation establishing reliable estimates for arbitrary groups of suppressed Mexican manzanas across these editions.

- **A Mexican comparator.** [IIEG Jalisco, Centro Barranquitas, final note on p. 3](https://iieg.gob.mx/ns/wp-content/uploads/2022/02/Analisis-366-CENTRO-BARRANQUITAS.pdf#page=3) uses one for stars in neighbourhood sums and warns of inconsistent totals. This motivates a baseline. It supplies no validation against the missing values.
- **Model complexity.** [Quick 2019, Table 1 and Figure 1](https://www.cdc.gov/pcd/issues/2019/18_0441.htm) applied suppression to complete historical US mortality data. Overall correlations were 0.73 for substitution, 0.74 for Poisson–gamma and 0.65 for a spatial model. Subgroup performance varied. These are rate correlations from a different application, not expected error rates here.
- **External validity.** [Dorfman 2018, §§1 and 3, Table 3](https://pmc.ncbi.nlm.nih.gov/articles/PMC7437903/) shows in simulations how nominal 95% coverage fell from 95.84% to 48.92% under a particular distribution shift in unsampled areas. An apparently precise interval can be unreliable for the least observed places.
- **Benchmarking and validation.** [UN guidance on benchmarking](https://millenniumindicators.un.org/wiki/spaces/SAE4SDG/pages/66060715/Evaluation%20and%20Benchmarking) describes reconciling estimates to reliable higher-level information. [Merfeld et al. 2025, §F](https://unstats.un.org/UNSDWebsite/statcom/session_56/documents/BG-3p-Geospatial_SAE_Primer-E.pdf#page=57) discuss independent references, simulation and geographic validation. A model evaluated only at totals it was forced to match has passed an accounting check.

## Evidence required before adoption

1. **Define the decision first.** Freeze the target queries, acceptable absolute error in people, maximum systematic bias, tolerable tail error and decision thresholds. Include small and large catchments and partial AGEBs. Fractional block overlaps require a separate assumption about where people live within a block. No numerical acceptance threshold was supplied or inferred from these results.
2. **Use the strongest available reference.** Seek independent counts for realistic groups of blocks under the same definitions and release. [INEGI's 2020 basic questionnaire, person records, MZA](https://www.inegi.org.mx/rnm/index.php/catalog/632/variable/F15/V643?name=MZA) lists laboratory or remote processing for the block identifier. Investigate whether INEGI can score predetermined group totals. Availability, matching scope and authorization are unconfirmed. No request was submitted.
3. **Prevent leakage.** Hold out entire localities or regions together. Keep each evaluation query within one held-out fit. Mask equivalent releases, derived fields and dependent identities that would reveal the target. Retain only controls available under the scenario being tested. Evaluate reliable totals, starred totals, absent totals, missing denominators and whole-block suppression separately. Randomly hiding ordinary published values cannot reproduce selection into small-count suppression.
4. **Require evidence of stability.** Compare with the strongest simple applicable baseline, including equal and proportional splits. Measure signed bias, mean absolute error, root mean squared error, tail error, errors near decision thresholds and the fraction of queries answered. Report results by geography, group size, missing share and source edition. Evaluate interval coverage and width together. Compare methods on common cases and report abstentions. Use region-level resampling for paired performance differences. Treat the exploratory data here as already seen.
5. **Abstain explicitly.** If the full feasible interval supports the same decision, report that conclusion with its bounds. A point `t` has a guaranteed absolute error at most `d` if both endpoints are within `d` of it under verified constraints. Otherwise require independent evidence for the particular use. With no adequate evidence, leave the estimate null and expose coverage. Never imply a sum over non-null values is complete.
6. **Leave a durable record.** Freeze archive and member identities, source corrections, catalogue and method versions, training areas, splits, parameters, software environment, convergence status, any seeds, metrics and acceptance decisions. Record the reference for each released method and rerun these checks when definitions, data, boundaries or dependencies change. Keep this verification evidence independently of operational asset replacement.

**Decision status.** The catalogue and deterministic methods can be developed independently. The statistical method remains open. The strongest near-term improvement is to make exact deductions and area-level bounds reproducible, then demonstrate that a model changes a real decision for the better.
