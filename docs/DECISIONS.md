# Decisions

## 2026-12-09 — Post-preprint presentation and validation analyses

The corrected parent is `d9724652a80144eae8c282c972d550c37ce46028`, results label `2026-12-09`. The early-gas population includes admissions with known qualifying-gas timing and indeterminate IMV order. The two no-prior populations use the validated strict IMV classification. A clinical reason for visit is any codable nonadministrative category, including treatment, screening and prevention. The combined sensitivity is descriptive. The independent adjudicated sample was drawn uniformly from patients with an eligible earliest encounter in an earlier frame. Estimate paired prevalence discrepancy within that sample. Transport of sensitivity and specificity to the corrected all-admission population lacks support.

The rater and analysis stages produced the accepted extension at [commit `63e3682`](https://github.com/reblocke/Hypercap-CC-NLP/commit/63e36825307b15abedf72af3e0fb280ca01d9c62) with results label `2026-12-11`. The private acceptance receipt `ticket03-20261211-63e3682` records the input and manuscript hashes, claim reconciliation, reviewed aggregate manifest and portable checksums. The manuscript is awaiting author review.

## 2026-12-08 — Scientific corrections after refactor parity

The approved corrections retain the admission cohort, primary gas rule and classifier decision rules. ICU pH comes from verified typed items. Exact full-stay threshold flags replace first-value approximations. Descriptive IMV includes verified untimed evidence while temporal order requires a reliable observation time. The active ICD-9 dictionary explicitly identifies continuous invasive ventilation for 96.70–72. The ICD-10 ventilation-duration titles do not specify airway route. They and airway-placement-only codes remain billing comparators. The independent adjudicated benchmark uses private admission keys and count-based class F1. Historical numeric claims remain bound to the August producer.

## 2026-08-25 - GitHub review requires sealed capture and untimed provenance

Status: accepted

Context:
- A caller-supplied baseline SHA was not tied to the revision producing the
  captured files. Older manifests lacked some input and workbook hashes.
- Omitting the internal untimed-source flag from workbook exports left a
  no-source row indistinguishable from a genuine untimed-source row downstream.
- Capture required a pre-existing directory despite documenting a fresh-ID
  workflow.

Decision:
- New schema-v2 captures resolve the producing commit and require clean dated
  cohort, classifier, and analysis manifests with linked hashes for the exact
  parsed inputs and all captured outputs. Copy and integrity-check those
  manifests along with the captured artifacts; allow a different checkout.
- Create fresh requested baseline targets safely without overwriting an
  existing capture. Keep existing schema-v1 captures read-only, with mandatory
  integrity checks and explicit `legacy_unverified` producer provenance.
- Preserve the eleven workbook fields and keep the internal evidence flag out
  of every Excel export. Add a required private source-evidence sidecar with
  source-derived untimed membership, a common-source fingerprint, and a payload
  digest; require its approved transfer and manifest checksum.
- Derive temporal strata from timestamps and verified source evidence, and
  reject incorrect untimed/no-observed relabeling in either direction. This
  supersedes the earlier ambiguity allowance at the analysis boundary.

Consequences:
- Old unsealed renders cannot be relabeled as new verified captures. Preserve
  the original baseline and disclose its historical provenance limitation;
  never recapture it to clear a failure.
- Split-machine runs must transfer the sidecar and producer manifests with the
  workbook. Hashes guard integrity, not independent authenticity.
- These changes affect validation/provenance rather than the estimand, but
  require synthetic nonzero untimed-source tests and a complete clean-successor
  restricted acceptance run before a new GitHub review and merge.

## 2026-08-25 - Raw IMV timestamps are validated before preparation

Status: accepted

Context:
- The strict IMV validator rejected malformed timestamps in isolation, but the
  production load path first used permissive datetime coercion. Invalid cells
  could become `NaT` and pass as genuine missingness.

Decision:
- Parse the six required gas/IMV timestamp columns with the notebook-local
  strict parser before validating their source-derived relationships.
- Require the legacy `first_imv_time` column at the initial schema boundary;
  do not manufacture or replace missing required fields through optional
  fallback helpers.
- Execute the production timestamp-preparation statements in regression tests,
  covering every required field in gas-positive and ICD-only rows, plus valid
  mixed-format timestamps and genuine missingness.
- Preserve existing optional ED/NIV timestamp behavior and all analysis rules.

Consequences:
- The fix changes failure behavior for malformed handoffs, not the scientific
  estimand or expected results for valid handoffs.
- The clean successor still requires the full restricted acceptance rerun and
  comparison with the unchanged original baseline before the PR hold is cleared.

## 2026-08-25 - IMV acceptance safeguards are source-derived and immutable

Status: accepted

Context:
- A split-machine handoff can carry internally consistent but stale derived IMV
  fields unless the analysis stage reconstructs them from component timestamps.
- Semantic parity is not a reliable control if a captured baseline can be
  altered after capture or if substantive sheet names are misclassified as
  documentation by substring.
- The untimed-official-source flag is an internal QA field and must not leak
  through optional row-level archive paths.

Decision:
- Recompute all reconstructable IMV timing fields from the three robust source
  timestamps at the analysis boundary and reject any mismatch.
- Treat captured parity baselines as immutable evidence: validate every copy
  against its schema-versioned manifest before comparing current outputs, and
  fail closed on any integrity or inventory error.
- Use an exact normalized per-workbook documentation-sheet allowlist; names that
  merely contain documentation-like tokens remain substantive.
- Route every optional row-level cohort archive through one nonmutating export
  sanitizer that drops and asserts absence of internal-only fields.

Consequences:
- The existing schema-v1 baseline remains usable when its recorded semantic
  signatures validate; it is not silently overwritten or recaptured after a
  parity failure.
- These safeguards should not change scientific estimates. Any numerical drift
  on the corrected successor run is an acceptance blocker requiring separate
  investigation.
- A successor commit requires the complete restricted-data rerun, parity check,
  archive-enabled privacy smoke test, and aggregate/visual QA before scientific
  acceptance is restored.

## 2026-08-25 - IMV timing is a noncausal sensitivity anchored to the qualifying gas

Status: accepted

Context:
- The primary cohort allows a qualifying blood gas at any time from ED arrival
  through discharge, so some admissions may first satisfy the blood-gas rule
  after invasive mechanical ventilation (IMV) has been documented.
- Existing 6-hour and 24-hour gas sensitivities do not directly compare the
  first qualifying PCO2 timestamp with the first reliable observed IMV
  timestamp.
- The legacy broad chart-label regex can count nonspecific labels such as a
  ventilator mode without confirming invasive ventilation and is therefore not
  sufficiently specific for the new temporal subgroup.

Decision:
- Keep the primary cohort, existing primary estimates, and all existing
  regression/prediction-model settings unchanged.
- Require the official
  `{BQ_PHYSIONET_PROJECT}.{BQ_DATASET_DERIVED}.ventilation` concept filtered to
  `ventilation_status = 'InvasiveVent'`, joined from `stay_id` to `hadm_id`
  through ICU `icustays`.
- Before extraction, require exactly one row in the official derived
  `_metadata` attribute/value table with `attribute = mimic_version` and
  `value = 3.1`. Missing metadata, a different version, or an inaccessible
  `ventilation` table is a hard failure; a derived `bg` table and the legacy
  regex are not fallback sources.
- Combine the earliest official derived episode with explicit ICU
  `procedureevents` item IDs `224385` (Intubation) and `225792` (Invasive
  Ventilation), after validating both normalized labels against `d_items`.
- Compare the earliest of those robust timestamps directly with
  `qualifying_pco2_time` using strict `<` and `>` ordering. Apply no buffer or
  rounding; exact ties, missing qualifying-gas time, and IMV evidence without a
  reliable timestamp are indeterminate.
- Retain `first_imv_time`, `imv_chart_flag`, and `imv_flag` only for QA and
  discordance assessment, not temporal classification.
- Define the sensitivity cohort as gas-positive admissions classified
  `no_observed_imv` or `qualifying_gas_before_imv`; exclude
  `timing_indeterminate` and ICD-only admissions.
- Produce an aggregate cohort QA audit, a seven-sheet IMV sensitivity workbook,
  Figure S10 with patient-cluster bootstrap intervals, and a prespecified
  aggregate manuscript-summary Markdown file. No row-level identifiers or raw
  chief-complaint text may enter these outputs.

Consequences:
- Temporal ordering may identify post-IMV-ascertained hypercapnia but cannot
  establish that IMV caused, induced, or newly produced hypercapnia. Manuscript
  language must remain neutral and must not use `iatrogenic`,
  `ventilator-induced`, or `new-onset hypercapnia` as derived labels.
- NIV, ventilator settings, extubation, reintubation, causal models, regression
  adjustment, and hypothesis tests remain out of scope.
- A full rerun requires access to HOSP, ICU, ED, and the official derived
  dataset on the cohort-extraction machine. Split-machine execution requires a
  securely transferred, current private handoff; repository sync alone does not
  provide it.
- No IMV timing counts or prevalence estimates are current until the restricted
  pipeline reruns successfully and its aggregate outputs pass denominator and
  privacy checks.

## 2026-06-07 - Paired qualifying-gas pH audit precedes acidemia contract change

Status: accepted

Context:
- The manuscript acidemia figures are useful but can be misleading if pH is not paired to the same specimen or panel as the qualifying pCO2.
- Local early-gas review showed near-complete same-panel pH for within-24h qualifying-gas admissions, but the broad any-time gas cohort still needs a formal paired-pH completeness audit.
- Silently switching Figure 4 to paired qualifying-gas pH before that audit could drop an unknown fraction of broad gas-positive admissions.

Decision:
- The cohort notebook now exports paired qualifying-gas pH fields for the earliest qualifying pCO2 across the full any-time gas cohort.
- Pairing is based on admission, source branch, site, and panel time, preferring exact matches and then nearest matches within a narrow tolerance; pH availability does not determine the qualifying gas selection.
- The cohort stage writes an aggregate-only paired-pH completeness audit by broad gas-positive, 24h gas, 6h gas, late gas, ICD+gas, and ICD-only scopes.
- A 2026-06-06 private rerun before stricter ICU site-compatible pairing suggested near-complete broad paired-pH availability (11,520 of 11,521 broad gas-positive admissions). Those counts are pre-strict-site-pairing evidence only; the stricter contract requires a new private cohort rerun before using paired-pH completeness counts as current support for manuscript claims.
- Figure 4 now uses pH from the same specimen/panel as the earliest qualifying pCO2 when available; the source-priority pH rule remains only as a denominator/context audit.
- Figure 4 and Figure S1 source workbooks include denominator and missingness sheets.

Consequences:
- Manuscript wording should describe the paired qualifying-gas pH rule plainly and report denominator/missingness support for Figure 4 and Figure S1.
- Because the analysis notebook is configured to use paired qualifying-gas pH for Figure 4, it fails closed when `qualifying_ph` is absent from the private handoff workbook.
- Public outputs remain aggregate-only; paired pH fields are restricted row-level handoff fields and must not be committed.

## 2026-06-07 - Gas timing safeguard supports ED-triage chief complaint interpretation

Status: accepted

Context:
- Chief complaint text is measured at ED triage, while gas-based hypercapnia ascertainment can occur later in the admission.
- The cohort-stage contract intentionally keeps broad EHR ascertainment by ICD code or qualifying pCO2 after ED presentation through discharge.
- Reviewers may question whether chief complaint distributions describe presentation-time hypercapnia when the first qualifying gas occurs many hours after ED arrival.

Decision:
- The broad EHR-ascertained admission-level cohort remains the primary analysis cohort.
- `Hypercap CC NLP Analysis.qmd` elevates gas timing to an analysis-stage inferential safeguard by comparing RFV prevalence across the broad cohort, first qualifying gas within 24h, first qualifying gas within 6h, any ICD-positive admissions, and ICD-positive admissions with qualifying gas within 24h.
- The timing comparison is exported as an aggregate-only secondary workbook and summarized in the working manuscript draft as a main-text safeguard.
- The cohort-stage enrollment logic is not changed by this safeguard.

Consequences:
- Manuscript wording should distinguish broad EHR ascertainment from presentation-linked early-gas sensitivity cohorts.
- Static tests should enforce the timing-safeguard output contract and the 6h/24h cohort definitions without requiring private MIMIC data.

## 2026-05-30 - Public release branches exclude restricted/generated artifacts

Status: accepted

Context:
- The journal-submission repository needs a public release surface similar to the NRH-SCI-Vent release pattern.
- Earlier private development history included MIMIC-derived workbooks, draft manuscript artifacts, debug logs, generated outputs, and local metadata.
- Public reproducibility requires clear code/data boundaries because row-level MIMIC-derived artifacts cannot be redistributed.

Decision:
- Public release branches contain source code, Quarto notebooks, tests, specifications, documentation, and public classifier resources only.
- Public release branches must not track `MIMIC tabular data/`, `Drafts/`, `Results/`, `artifacts/`, `debug/`, `outputs/`, `tmp/`, `Legacy Code/`, local metadata, Office/PDF/image exports, generated Excel workbooks, release zips, or credentials.
- Generated manuscript assets may be attached outside git as reviewed GitHub/Zenodo release assets with checksums and a manifest.
- Legacy `.ipynb` compatibility notebooks and conversion helpers are retired from the public release surface.

Consequences:
- `Makefile` documents and exposes Quarto-first targets only.
- Static tests enforce public-release hygiene in addition to notebook self-containment.
- Private full-history backups must stay outside any repository that may later become public.

## 2026-04-18 - Canonical generated outputs live in `Results/YYYY-MM-DD`

Status: accepted

Context:
- The previous output contract split generated files across the repository root, `artifacts/reports/<run_id>/`, `annotation_agreement_outputs_nlp/`, `artifacts/Reyan Run Mar 31/`, and `Drafts/Apr 16 2026/`.
- That made reruns and cleanup harder because canonical outputs, QA sidecars, and working-draft files were intermixed.
- The project now needs a single canonical generated-output surface that leaves all of `Drafts/` untouched.

Decision:
- Generated notebook PDFs, figures, tables, HTML bundles, and prior root-level analysis exports now write to a flat `Results/YYYY-MM-DD/` directory.
- `RESULTS_DATE` is the canonical date selector for generated outputs, with `RESULTS_DIR=Results/<date>`.
- `artifacts/` is reserved for QA/debug/manifests only, including:
  - `artifacts/qa/cohort/`
  - `artifacts/qa/rater_agreement/`
  - `artifacts/qa/analysis/`
- `Drafts/` is manual-only working space and is no longer a canonical render target.
- Stale generated outputs outside `Drafts/` are archived under `Legacy Code/generated-output-archive/<date>/`, preserving original relative paths.

Consequences:
- `Makefile`, notebook stage contracts, and documentation should no longer describe `artifacts/reports/<run_id>/`, root-level “latest PDF” copies, `annotation_agreement_outputs_nlp/`, or `Drafts/Apr 16 2026/` as canonical render targets.
- Manual cleanup/migration tooling must avoid modifying any files under `Drafts/`.
- The 2026-04-17 merged-analysis decision remains in force for stage ownership, but its old output-location language is superseded by this decision.
- The live current-state contract now belongs in `docs/SPEC.md`; this file records the rationale and superseded location contracts.

## 2026-04-17 - Renderable Quarto notebooks must be self-contained

Status: accepted

Context:
- The main 4-stage pipeline and manuscript-facing analysis notebooks are the canonical execution surface for collaborators.
- Reproducibility requires that sharing a `.qmd` plus the declared input data is sufficient to recreate that stage without repo-local Python modules.

Decision:
- Renderable analysis notebooks must not rely on runtime imports from `src/` or other repo-local packages.
- Execution-critical helpers for cohort assembly, classifier logic, agreement analysis, and manuscript analysis must live in clearly labeled `Local helper functions` sections inside the corresponding `.qmd` files.
- `src/` remains available for QA, contracts, audits, parity checks, tests, and offline scripts that are not required at notebook render time.
- Small helper duplication across notebooks is acceptable when needed to preserve notebook self-containment.

Consequences:
- Notebook contract tests should fail on `src/` path injection or repo-local runtime imports in renderable notebooks.
- Tests for notebook-native helpers should execute code extracted from the `.qmd` source rather than importing analysis logic from `src/`.

## 2026-04-17 - Merge Reyan manuscript outputs into the Analysis notebook

Status: accepted

Context:
- `Hypercap CC NLP Analysis.qmd` and `Hypercap CC NLP Reyan Figures.qmd` had drifted into overlapping analysis/manuscript responsibilities.
- The manuscript draft already uses canonical numbering `Figure 1`-`Figure 5` and `Table 1`-`Table 2`, but the notebook/export contract still used legacy Reyan names such as `Figure 1_NEW.xlsx` and `Figure7_Underlying_Data.xlsx`.
- Maintaining two renderable notebooks for the same stage created duplicated setup/helpers and made output provenance harder to follow.

Decision:
- `Hypercap CC NLP Analysis.qmd` is now the single executable notebook for the combined analysis + manuscript-facing stage.
- At the time of this decision, manuscript-facing assets were written directly to `Drafts/Apr 16 2026/` on the canonical manuscript filenames:
  - `Figure 1.pdf`
  - `Figure 2-5.png/.xlsx`
  - `Table 1-2.pdf/.xlsx`
- At the time of this decision, retained non-manuscript outputs stayed under `artifacts/Reyan Run Mar 31/`, but used descriptive filenames rather than legacy figure numbers.
- `make quarto-reyan-figures` remains only as a compatibility alias and renders `Hypercap CC NLP Analysis.qmd` instead of a separate Reyan notebook.
- The output-location portion of this 2026-04-17 decision is superseded by the 2026-04-18 `Results/YYYY-MM-DD` contract and by `docs/SPEC.md`; the stage-ownership portion remains in force.

Consequences:
- Notebook/documentation/tests should no longer treat `Hypercap CC NLP Reyan Figures.qmd` as an active canonical stage.
- The merged Analysis notebook owns the manuscript-aware export registry, figure manifest, and manuscript asset verification.
- Legacy Reyan filenames such as `Figure 1_NEW.xlsx`, `Figure 2_NEW.xlsx`, `Figure7_Underlying_Data.xlsx`, and `timing_acidemia_summary.xlsx` are no longer the canonical manuscript output contract.

## 2026-04-17 - Main manuscript figure set is flow/workflow + 3 prevalence results figures

Status: accepted

Context:
- After the multi-label RFV refactor and estimand clarification, the manuscript's primary estimand is admission-level, non-mutually-exclusive prevalence rather than mutually exclusive composition.
- The previous merged notebook still treated acidemia timing as a fifth main figure and did not surface the analytic cohort flow in the main figure set.
- The manuscript narrative is cleaner when the main Results figures follow cohort yield/flow first, then primary and secondary prevalence comparisons.

Decision:
- The canonical main-manuscript figure contract is now:
  - `Figure 1.pdf` = two-panel analytic cohort construction, mutually exclusive ascertainment strata, and chief complaint NLP workflow
  - `Figure 2.png/.xlsx` = grouped presenting category prevalence across overlapping ascertainment indicators
  - `Figure 3.png/.xlsx` = grouped presenting category prevalence across age groups
  - `Figure 4.png/.xlsx` = grouped presenting category prevalence across acidemia severity bands
- Acidemia timing is demoted to supplement as `Figure S1.png/.xlsx`.
- RFV1-only stacked-bar sensitivity figures are supplement-only as `Figure S2-S5`.
- The expanded ascertainment-overlap figure remains supplement-only as `Figure S6`, showing the full source-specific ABG/VBG/ICD/UNKNOWN-source gas overlap so indeterminate-source gas is visible without crowding the main Figure 1 workflow.
- Time-to-gas and recognition figures are supplement-only as `Figure S7-S8`.
- Primary multi-label prevalence figures share a common grouped-category order, a common x-axis scale, and the grouped label `Other grouped RFV categories`.

Consequences:
- At the time of this decision, `Drafts/Apr 16 2026/` should no longer contain canonical main-manuscript `Figure 5.*` assets after render.
- The draft manuscript should reference timing as `Supplementary Figure S1`, not as main `Figure 5`.
- The output-location portion of this consequence block is historical and superseded by the 2026-04-18 `Results/YYYY-MM-DD` contract and `docs/SPEC.md`.
