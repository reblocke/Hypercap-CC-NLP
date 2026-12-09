# Manuscript mapping

The most recent [working manuscript](../working-drafts/README.md) is dated September 24, 2026. The four-stage workflow generates the exhibits below in the private dated results directory. The final analysis stage assembles the allowlisted files in `submission_assets/`. The run-level `submission_manifest.xlsx`, `submission_manifest.csv` and `OUTPUTS_README.md` describe the run, and `submission_assets_manifest.csv` identifies the packaged files.

## Main manuscript

| Exhibit | Analysis quantity | Source in dated results |
|---|---|---|
| Figure 1 | Cohort construction, mutually exclusive ascertainment strata and the NLP workflow | `Figure 1.pdf`, `Ascertainment_Flow_Diagram_Summary.xlsx`, `Cohort_Construction_and_Definitions.xlsx` |
| Figure 2 | Admission-level grouped RFV prevalence by overlapping ABG, VBG and ICD indicators | `Figure 2.pdf`, `Figure 2.xlsx` |
| Figure 3 | Grouped RFV prevalence by age | `Figure 3.pdf`, `Figure 3.xlsx` |
| Figure 4 | Grouped RFV prevalence by qualifying-gas pH | `Figure 4.pdf`, `Figure 4.xlsx`, including its denominator and pH source audits |
| Table 1 | Baseline characteristics, descriptive ventilation and other hospital outcomes | `Table 1.xlsx`; the working draft combines smaller race categories in its display |
| Table 2 | Canonical RFV prevalence using all five label slots, with each admission counted once per category | `Table 2.xlsx`; `Prevalence_Uncertainty.xlsx` preserves the underlying estimates and bootstrap summaries |
| Table 3 | Combined presentation timing and documented IMV sensitivity in five populations | `Table 3.xlsx` and `Table 3.pdf` |

## Supplement and sensitivity results

| Exhibit or claim | Source in dated results |
|---|---|
| S1, RFV prevalence by acidemia timing | `Figure S1.pdf` and `Figure S1.xlsx`, including exclusions for missing pH timing |
| S2–S5, first-priority RFV by ascertainment indicator, age, pH severity and acidemia timing, respectively | The analysis renders the four profiles directly from admission-level first-priority assignments in `Figure S2.pdf` through `Figure S5.pdf`. `Sensitivity_Primary_Label_Table_2.xlsx` gives the overall first-priority table |
| S6, overlap across ABG, VBG, ICD and unknown-source gas | `Figure S6.pdf`, `Figure S6.xlsx`; `Ascertainment_Overlap_Intersections.xlsx` also supplies the historical numeric audit |
| S7, time to the first qualifying gas, and S8, ICD recognition by qualifying PCO2 | `Figure S7.pdf`, `Figure S7.xlsx`, `Figure S8.pdf`, `Figure S8.xlsx` |
| S9, RFV prevalence by bicarbonate alone | `Figure S9.pdf`, `Figure S9.xlsx`; `Supplementary_Table_Acid_Base_Source_Missingness.xlsx` records source availability and band definitions |
| S10, observed IMV relative to the qualifying gas | `Figure S10.pdf`, `Figure S10.xlsx`, `IMV_Qualifying_Gas_Timing_Sensitivity.xlsx`, and `imv_timing_manuscript_summary.md` |
| Early qualifying gas (<6 h and ≤24 h), including ICD-positive admissions with qualifying gas by 24 h | `Timing_Safeguard_RFV_Comparison.xlsx` supplies the Results text |
| First eligible admission per patient | `First_Admission_Sensitivity.xlsx` |
| Gas source, unknown-source gas, administrative-only exclusions, and stricter PCO2 thresholds | `Sensitivity_Analysis_Suite.xlsx`; the bundle includes both exact full-stay threshold sheets. The historical run did not produce an ICD-era sensitivity |
| Supplementary Appendix 1, classifier methods, taxonomy and direct adjudicated benchmark | The classifier and rater stages produce `NLP_Classifier_Supplement_Tables.xlsx` and `Rater_Benchmark_Supplement_Tables.xlsx`. The analysis stage selects sheets for `Appendix_1_Classifier.xlsx` and `Appendix_1_Validation.xlsx`. The full upstream workbooks remain private. |
| Presentation and timing extension | `Presentation_Timing_Supplement.xlsx` supplies full RFV distributions, clinical composition, direct contrasts and ambiguity-window results. |
| Paired prevalence discrepancy | The `prevalence_discrepancy` sheet in the validation appendix compares the adjudicated and scored visits. |

The September source draft has captions through S9. The submission candidate calls out Figure S10, identifies each comparator and shows indeterminate timing separately. Its cohort provenance is the aggregate `artifacts/qa/cohort/imv_qualifying_gas_timing_audit.csv`.

## Scientific corrections

| Result | Current producing rule |
|---|---|
| Figures 4 and S4, missingness and first-admission pH strata | Qualifying gas with a unique site-compatible pH within ten elapsed minutes. LAB pairing requires the same specimen. |
| Table 1 and IMV group characteristics | Documented IMV includes reliable timed and verified untimed evidence. Figure S10 uses strict order of the reliable timestamps relative to the gas. |
| Stricter PCO2 sensitivities | Full-stay gas flags supply each stricter set and its ICD-or-gas union. The separate unknown-source exclusion removes any admission with a qualifying unknown-source gas. |
| Appendix 1 validation | Class-specific F1 uses confusion counts. The headline benchmark uses mean visit-level set F1 on the same verified adjudicated admissions. |

The August evidence retains the candidate phenotype catalogue, legacy post-ventilation-only exclusion, combined pH/bicarbonate states, ventilation regressions and secondary clinical outcome plots. The current submission render retires these outputs. Git history preserves their producers and the [numeric claims ledger](NUMERIC_CLAIMS.yml) continues to address the original run.
