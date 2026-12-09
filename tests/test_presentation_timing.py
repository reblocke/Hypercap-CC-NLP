"""Production-path checks for the post-preprint timing and interpretation exhibit."""
from pathlib import Path
import re

import numpy as np
import pandas as pd
import pytest

from test_analysis_core import HELPERS


def _outputs(frame, replicates=200):
    notebook = Path(__file__).resolve().parents[1] / "Hypercap CC NLP Analysis.qmd"
    functions = re.search(
        r"```\{python\}\n#\| label: presentation-timing-functions\n(.*?)```",
        notebook.read_text(), re.S,
    )
    assert functions, "The presentation timing functions must be available in the analysis notebook."
    namespace = dict(HELPERS)
    exec(compile(functions[1], str(notebook), "exec"), namespace)
    labels = HELPERS["build_rfv_label_artifacts"](frame)["encounter_level"]
    prepared = frame.join(labels[["analytical_label_set", "semantic_group_set"]])
    return namespace["build_presentation_timing_outputs"](prepared, n_bootstrap=replicates, seed=77)


def _fixture():
    time = pd.Timestamp("2001-06-01 12:00")
    strata = ["no_observed_imv", "qualifying_gas_before_imv", "imv_before_qualifying_gas",
              "qualifying_gas_before_imv", "timing_indeterminate", "not_applicable_no_qualifying_gas",
              "timing_indeterminate", "imv_before_qualifying_gas", "no_observed_imv",
              "not_applicable_no_qualifying_gas"]
    respiratory = "Symptom – Respiratory"
    injury = "Injuries & adverse effects"
    gas = [1, 1, 1, 1, 1, 0, 1, 1, 1, 0]
    gaps = [None, -30, 60, -61, 0, None, None, 120, None, None]
    first = [pd.NaT if m is None else time - pd.Timedelta(minutes=m) for m in gaps]
    return pd.DataFrame({
        "subject_id": [1, 1, 2, 3, 4, 5, 6, 7, 8, 8], "hadm_id": range(100, 110),
        "any_hypercap_icd": [0, 0, 0, 0, 1, 1, 1, 0, 0, 1], "pco2_threshold_any": gas,
        "dt_qualifying_hypercapnia_hours": [0, 5.5, 6, 5, 2, np.nan, 1, 24, 24.01, np.nan],
        "no_prior_observed_imv": pd.array([True, True, False, True, None, None, None, False, True, None], dtype="boolean"),
        "imv_qualifying_gas_order": strata,
        "qualifying_pco2_time": [time if flag else pd.NaT for flag in gas],
        "first_observed_imv_time": first, "first_derived_imv_starttime": first,
        "first_intubation_procedure_time": [time + pd.Timedelta(minutes=3) if i == 2 else pd.NaT for i in range(10)],
        "first_invasive_ventilation_procedure_time": pd.NaT,
        "RFV1_name": [respiratory, "Administrative", injury, injury, "Uncodable/Unknown", "",
                      "Diagnostic/Screening/Preventive", respiratory, respiratory, "Administrative"],
        "RFV2_name": ["", "", respiratory, "Administrative", "", "", "Uncodable/Unknown", "Administrative", "", ""],
        "RFV3_name": "", "RFV4_name": "", "RFV5_name": "",
    }, index=[44, 13, 22, 20, 6, 71, 18, 3, 37, 4])


def test_populations_clinical_states_and_contrasts(tmp_path):
    tables = _outputs(_fixture())
    pop = tables["Population_Estimates"].set_index(["population", "category"])
    resp = pop.xs("Respiratory", level="category")
    assert resp.admissions.to_dict() == {"broad": 10, "all_gas": 8, "early_gas": 5, "no_prior": 4, "early_no_prior": 3}
    assert resp.loc["early_no_prior", "patients"] == 2
    assert resp.loc["early_no_prior", "prevalence_percent"] == pytest.approx(100/3)
    assert pop.loc[("early_no_prior", "No respiratory RFV"), "n_positive"] == 2
    assert pop.loc[("early_no_prior", "Nonrespiratory clinical RFV without respiratory"), "n_positive"] == 1
    assert resp.loc["early_no_prior", "retained_percent"] == 37.5
    assert resp.loc["early_no_prior", "difference_pp"] == pytest.approx(100/3 - 50)
    c = tables["Clinical_Composition"].query("population == 'broad'").set_index("clinical_state").admissions
    assert c.to_dict() == {"respiratory_without_other_clinical": 3, "respiratory_with_other_clinical": 1,
                          "nonrespiratory_clinical_without_respiratory": 2, "administrative_only": 2, "uncodable_or_empty": 2}
    direct = tables["Direct_Contrasts"].query("category == 'Respiratory'").set_index("contrast")
    assert direct.loc["gas_before_vs_imv_before", "difference_pp"] == -100
    assert direct.loc["no_prior_vs_imv_before", "difference_pp"] == -50
    assert len(tables["RFV_Distribution"]) == 5 * (17 + 6)
    for name, frame in tables.items():
        assert not {"subject_id", "hadm_id", "ed_stay_id", "chiefcomplaint"} & set(frame.columns), name
    path = tmp_path / "synthetic_presentation.xlsx"
    with pd.ExcelWriter(path) as writer:
        for name, table in tables.items():
            table.to_excel(writer, sheet_name=name, index=False)
    assert pd.read_excel(path, sheet_name="Direct_Contrasts").shape == tables["Direct_Contrasts"].shape


def test_windows_use_signed_exact_boundaries_and_preserve_untimed_cases():
    data = _fixture()
    out = _outputs(data)
    window = out["Window_Estimates"].query("category == 'Respiratory'").set_index(["window_minutes", "population"])
    assert [window.loc[(w, "early_no_prior"), "admissions"] for w in (0, 30, 60)] == [3, 2, 2]
    assert [window.loc[(w, "no_prior"), "admissions"] for w in (0, 30, 60)] == [4, 3, 3]
    changes = out["Window_Reclassification"]
    assert changes.query("window_minutes == 60 and window_stratum == 'timing_indeterminate'").admissions.sum() == 4
    assert changes.query("window_minutes == 30 and window_stratum == 'timing_indeterminate'").admissions.sum() == 3
    assert changes.query("window_minutes == 60 and window_stratum == 'no_observed_imv'").admissions.sum() == 2
    assert out["Signed_Gaps"].admissions.sum() == 8
    assert out["Source_Concordance"].query("ordering_conflict == True").admissions.sum() == 1
    # Check both signs just outside an inclusive boundary, with independently ordered timestamps.
    for idx, minutes in ((13, -30), (22, 60)):
        time = data.loc[idx, "qualifying_pco2_time"] - pd.Timedelta(minutes=minutes)
        time += pd.Timedelta(microseconds=1 if minutes < 0 else -1)
        data.loc[idx, ["first_observed_imv_time", "first_derived_imv_starttime"]] = time
    changes = _outputs(data)["Window_Reclassification"]
    assert changes.query("window_minutes == 30 and window_stratum == 'timing_indeterminate'").admissions.sum() == 2
    assert changes.query("window_minutes == 60 and window_stratum == 'timing_indeterminate'").admissions.sum() == 3


def test_bootstrap_uses_patient_multiplicity_and_reports_undefined_contrast():
    data = _fixture()
    # Independent reconstruction of the no-prior minus all-gas contrast using patient IDs, row masks and simple counts.
    gas = data.loc[data.pco2_threshold_any.eq(1)]
    patients = np.sort(gas.subject_id.unique())
    rng = np.random.default_rng(77)
    differences = []
    for _ in range(400):
        sampled = rng.choice(patients, size=len(patients), replace=True)
        weights = gas.subject_id.map(pd.Series(sampled).value_counts()).fillna(0)
        keep = gas.no_prior_observed_imv.fillna(False)
        rf = gas[["RFV1_name", "RFV2_name"]].eq("Symptom – Respiratory").any(axis=1)
        if weights[keep].sum():
            differences.append(100 * ((weights[keep] * rf[keep]).sum()/weights[keep].sum() - (weights * rf).sum()/weights.sum()))
    row = _outputs(data, 400)["Population_Estimates"].query("population == 'no_prior' and category == 'Respiratory'").iloc[0]
    assert row.difference_valid_replicates == len(differences)
    assert [row.difference_ci_lower, row.difference_ci_upper] == pytest.approx(np.quantile(differences, [.025, .975]))
    no_prior_only = data.loc[data.imv_qualifying_gas_order.ne("imv_before_qualifying_gas")]
    missing = _outputs(no_prior_only)["Direct_Contrasts"]
    assert missing.difference_pp.isna().all() and missing.difference_ci_lower.isna().all()
    assert missing.difference_valid_replicates.eq(0).all()


def test_registered_extension_exports(tmp_path):
    import ast
    import matplotlib.pyplot as plt
    from openpyxl.styles import Alignment, Font, PatternFill
    from test_analysis_core import ANALYSIS_NOTEBOOK, _extract_python_chunks

    text = ANALYSIS_NOTEBOOK.read_text()
    exports = re.search(r"```\{python\}\n#\| label: presentation-timing-exports\n(.*?)```", text, re.S)
    assert exports, "The new analyses must be published through the active analysis stage."
    functions = {
        "display_path", "_relative_or_sanitized_path", "resolve_export_target", "register_export",
        "write_excel_export", "render_dataframe_pdf", "write_pdf_table_export", "format_table1_excel",
        "presentation_bootstrap", "presentation_estimate", "presentation_interval", "presentation_timestamps",
        "build_presentation_timing_outputs", "make_presentation_table",
    }
    constants = {"MANUSCRIPT_ASSET_FILENAMES", "SECONDARY_OUTPUT_FILENAMES", "ANALYSIS_FIGURE_STYLE",
                 "PRESENTATION_POPULATIONS", "PRESENTATION_OUTCOMES"}
    tree = ast.parse(_extract_python_chunks(ANALYSIS_NOTEBOOK))
    nodes = [node for node in tree.body
             if (isinstance(node, ast.FunctionDef) and node.name in functions)
             or (isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id in constants for t in node.targets))]
    raw = _fixture()
    labels = HELPERS["build_rfv_label_artifacts"](raw)["encounter_level"]
    namespace = dict(HELPERS, WORK_DIR=tmp_path, SECONDARY_OUTPUT_DIR=tmp_path, MANUSCRIPT_RESULTS_DIR=tmp_path,
                     analysis_export_registry={}, plt=plt, Font=Font, PatternFill=PatternFill, Alignment=Alignment,
                     analytic_df=raw.join(labels[["analytical_label_set", "semantic_group_set"]]))
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(ANALYSIS_NOTEBOOK), "exec"), namespace)
    exec(compile(exports[1], str(ANALYSIS_NOTEBOOK), "exec"), namespace)
    registry = namespace["analysis_export_registry"]
    assert set(registry) == {"table_3_xlsx", "table_3_pdf", "presentation_timing_supplement"}
    assert (tmp_path / "Table 3.pdf").read_bytes().startswith(b"%PDF")
    with pd.ExcelFile(tmp_path / "Table 3.xlsx") as table:
        assert table.sheet_names == ["Table_3", "Population_Estimates"]
        assert len(table.parse("Table_3")) == 5 and len(table.parse("Population_Estimates")) == 20
    with pd.ExcelFile(tmp_path / "Presentation_Timing_Supplement.xlsx") as supplement:
        assert supplement.sheet_names == ["RFV_Distribution", "Clinical_Composition", "Direct_Contrasts",
                                          "Window_Estimates", "Window_Reclassification", "Signed_Gaps",
                                          "Source_Concordance", "Definitions"]
        indeterminate = supplement.parse("Direct_Contrasts").query("category == 'Respiratory'")
        assert indeterminate.indeterminate_admissions.eq(2).all()
        assert indeterminate.indeterminate_prevalence_percent.eq(0).all()
