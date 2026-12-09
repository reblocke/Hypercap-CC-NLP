from __future__ import annotations

import ast
import hashlib
import json
from pathlib import Path
import re

import numpy as np
import pandas as pd
import pytest


NOTEBOOK = Path(__file__).resolve().parents[1] / "Rater Agreement Analysis.qmd"


def production_helpers():
    chunks = re.findall(r"```\{python\}\n(.*?)```", NOTEBOOK.read_text(), flags=re.S)
    names = {"validation_prevalence_discrepancy", "read_direct_classifier_receipt", "read_classifier_receipt"}
    funcs = [n for n in ast.parse("\n".join(chunks)).body
             if (isinstance(n, ast.FunctionDef) and n.name in names)
             or (isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name) and n.target.id == "RVC_CODE_TO_LABEL")]
    namespace = dict(np=np, pd=pd, hashlib=hashlib, json=json, re=re)
    exec(compile(ast.Module(funcs, type_ignores=[]), str(NOTEBOOK), "exec"), namespace)
    return namespace


def test_signed_discrepancy_pairs_patients_and_matches_manuscript_groups():
    calculate = production_helpers()["validation_prevalence_discrepancy"]
    resp, nerv, admin, unl = "RVC-SYM-RESP", "RVC-SYM-NERV", "RVC-ADMIN", "RVC-UNCL"
    gold = [{resp, unl}, {admin}, {resp}, {"RVC-SYM-GEN"}]
    pred = [{nerv}, {resp, admin}, {unl}, {resp}]
    table = calculate(gold, pred, [10, 10, 20, 20], n_boot=125).set_index("category")
    row = table.loc["Respiratory"]
    assert row[["n_admissions", "n_patients", "tp", "fp", "fn", "tn"]].tolist() == [4, 2, 0, 2, 2, 0]
    # Every sampled patient has one FP and one FN, so uncertainty is exactly zero.
    assert row[["human_pct", "nlp_pct", "discrepancy_pp", "ci_low_pp", "ci_high_pp", "valid_replicates"]].tolist() == [50, 50, 0, 0, 0, 125]
    assert table.loc["Nervous", "discrepancy_pp"] == 25
    assert np.isnan(table.loc["Nervous", "sensitivity"])
    assert table.loc["Nervous", "specificity"] == 0.75
    assert table.loc["Digestive", "human_positive"] == table.loc["Digestive", "nlp_positive"] == 0
    assert table.loc["Administrative", "discrepancy_pp"] == 0
    assert table.loc["Other grouped RFV categories", "discrepancy_pp"] == -25
    for invalid in ([10, 10, 20], [10, pd.NA, 20, 20]):
        with pytest.raises(ValueError):
            calculate(gold, pred, invalid, n_boot=2)


def test_classifier_replay_binds_clean_producer_date_and_hashes(tmp_path):
    read = production_helpers()["read_direct_classifier_receipt"]
    date, sheet = "2026-12-09", "cohort_cc_sample"
    directory = tmp_path / "MIMIC tabular data/prior runs"
    directory.mkdir(parents=True)
    path = directory / f"{date} classifier_run_manifest.json"
    receipt = {
        "stage": "classifier", "results_date": date,
        "git": {"commit": "b" * 40, "dirty": False},
        "annotation_benchmark": {"status": "written", "rows": 160, "sheet_name": sheet,
                                 **{k: "a" * 64 for k in ("source_sha256", "output_sha256", "visit_sha256", "segment_sha256")}},
        "outputs": {"canonical_output_sha256": "c" * 64},
    }
    path.write_text(json.dumps(receipt))
    producer, digest = read(tmp_path, date, sheet, 160)
    assert producer == receipt and digest == hashlib.sha256(path.read_bytes()).hexdigest()
    for altered in [
        {**receipt, "results_date": "2026-12-10"},
        {**receipt, "git": {"commit": "b" * 40, "dirty": True}},
        {**receipt, "annotation_benchmark": {**receipt["annotation_benchmark"], "segment_sha256": ""}},
    ]:
        path.write_text(json.dumps(altered))
        with pytest.raises(ValueError):
            read(tmp_path, date, sheet, 160)
    with pytest.raises(ValueError):
        read(tmp_path, "../2026-12-09", sheet, 160)


@pytest.mark.parametrize("same_date,present", [(True, True), (True, False), (False, True), (False, False)])
def test_direct_overlap_only_skips_absent_same_date_workbook(tmp_path, same_date, present):
    # A missing optional workbook can skip the same-date secondary audit. A bad
    # digest for an existing workbook or a missing replay source must stop it.
    code = NOTEBOOK.read_text().split("# Step 2: Load cohort-overlap NLP outputs", 1)[1]
    code = code.split("\n", 1)[1].split('cohort_overlap_join_audit["benchmark_source"]', 1)[0]
    path = tmp_path / "cohort.xlsx"
    if present:
        path.touch()

    def verify(*args):
        raise ValueError("workbook SHA-256 mismatch")

    skipped = []
    namespace = {
        "NLP_PATH": path, "NLP_SHEET": "sheet", "use_direct_annotation_benchmark": True,
        "classifier_source": {"canonical_output_sha256": "a" * 64},
        "read_verified_sheet": verify, "CLASSIFIER_RESULTS_DATE": "2026-12-09",
        "RESULTS_DATE": "2026-12-09" if same_date else "2026-12-10",
        "_cohort_overlap_not_run": lambda *args: skipped.append(args),
    }
    if present:
        with pytest.raises(ValueError, match="SHA-256 mismatch"):
            exec(code, namespace)
    elif same_date:
        exec(code, namespace)
        assert len(skipped) == 1
    else:
        with pytest.raises(FileNotFoundError):
            exec(code, namespace)


@pytest.mark.parametrize("cohort_present,matches", [(False, None), (True, 0), (True, 1)])
def test_secondary_overlap_status_reaches_the_report_and_workbook(tmp_path, cohort_present, matches):
    """A skipped diagnostic, measured zero and partial overlap have different published meanings."""
    source = NOTEBOOK.read_text()
    tree = ast.parse("\n".join(re.findall(r"```\{python\}\n(.*?)```", source, flags=re.S)))
    names = {"_cohort_overlap_not_run", "normalize_join_keys", "_validate_unique_keys", "_anti_join_keys",
             "build_join_key_diagnostics", "select_join_key_columns", "build_join_key_inventory",
             "build_r3_nlp_join_audit", "validate_required_columns", "validate_unique_keys"}
    helpers = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names]
    ns = dict(pd=pd, np=np, re=re, R3_NLP_TARGET_SAMPLE_N=160, R3_NLP_GATE_POLICY="warn_below_target_fail_on_zero")
    exec(compile(ast.Module(helpers, []), str(NOTEBOOK), "exec"), ns)
    ns.update(NLP_PATH=tmp_path / "cohort.xlsx", NLP_SHEET=0, use_direct_annotation_benchmark=True,
              classifier_source={"canonical_output_sha256": "a" * 64},
              read_verified_sheet=lambda *args: pd.DataFrame({"hadm_id": [1 if matches else 3], "RFV1_name": ["R"]}),
              RESULTS_DATE="2002-01-01", CLASSIFIER_RESULTS_DATE="2002-01-01",
              df_r3=pd.DataFrame({"hadm_id": [1, 2]}), nlp_name_cols=["RFV1_name"],
              nlp_key_candidates=["hadm_id"], n_before=2, n_after=2, benchmark_source="annotation_direct")
    if cohort_present:
        ns["NLP_PATH"].touch()
    start = source.index("if use_direct_annotation_benchmark", source.index("# Step 2: Load cohort-overlap NLP outputs"))
    end = source.index("if use_direct_annotation_benchmark:", source.index('cohort_overlap_join_audit["benchmark_source"]', start))
    exec(source[start:end], ns)
    audit = ns["cohort_overlap_join_audit"]
    expected_status = "completed" if cohort_present else "not_run"
    assert audit["matched_rows"] == matches
    assert audit["diagnostic_status"] == expected_status
    if cohort_present and matches == 0:
        with pytest.raises(ValueError, match="zero matched"):
            ns["build_r3_nlp_join_audit"](ns["df_r3"], ns["df_nlp_cohort"], ["hadm_id"])

    start = source.index("human_human_denominator_text =")
    exec(source[start:source.index("print(human_human_denominator_text)", start)], ns)
    text = ns["nlp_benchmark_denominator_text"]
    assert ("not run" in text.lower()) == (matches is None)
    if matches is not None:
        assert f"matched {matches} of 2" in text

    ns.update(join_key_strategy="hadm_id", r3_join_keys=["hadm_id"], BENCHMARK_SOURCE_REQUESTED="auto",
              df_join=ns["df_r3"], df_nlp=ns["df_r3"], unmatched_adjudicated=[], unmatched_nlp=[],
              join_audit={"matched_rows": 2, "unmatched_adjudicated_rows": 0, "unmatched_nlp_rows": 0},
              ANNOTATION_BENCHMARK_NLP_PATH=tmp_path, ANNOTATION_VISIT_CANDIDATE_SCORES_PATH=tmp_path,
              ANNOTATION_SEGMENT_CANDIDATE_SCORES_PATH=tmp_path, BOOTSTRAP_SEED=77)
    def assignment(name):
        return next(n for n in tree.body if isinstance(n, ast.Assign) and ast.unparse(n.targets[0]) == name)
    for key in ("rater_denominator_summary", "benchmark_notes"):
        exec(compile(ast.Module([assignment(key)], []), str(NOTEBOOK), "exec"), ns)
    den = ns["rater_denominator_summary"].set_index("metric").value
    notes = ns["benchmark_notes"].set_index("note").value
    assert den["cohort_overlap_status"] == notes["cohort_overlap_status"] == expected_status
    assert pd.isna(den["cohort_overlap_matched_rows"]) if matches is None else den["cohort_overlap_matched_rows"] == matches
    assert ("not run" in notes["cohort_overlap_audit"].lower()) == (matches is None)
    headline = assignment("headline_payload").value
    for key, expected in [("cohort_overlap_status", expected_status), ("cohort_overlap_matched_rows", matches)]:
        expression = headline.values[[k.value for k in headline.keys].index(key)]
        assert eval(compile(ast.Expression(expression), str(NOTEBOOK), "eval"), ns) == expected



def test_quarto_rater_delegates_optional_input_to_the_notebook(tmp_path):
    import os
    import subprocess

    (tmp_path / "Makefile").write_bytes((NOTEBOOK.parent / "Makefile").read_bytes())
    fake = tmp_path / "quarto"
    fake.write_text("#!/bin/sh\nmkdir -p artifacts/qa/rater_agreement Results/2002-01-01\n"
                    "touch artifacts/qa/rater_agreement/R3_vs_NLP_summary.txt 'Results/2002-01-01/Rater Agreement Analysis.pdf'\n")
    fake.chmod(0o755)
    env = {**os.environ, "PATH": str(tmp_path) + os.pathsep + os.environ["PATH"],
           "RATER_BENCHMARK_SOURCE": "annotation_direct"}
    subprocess.run(["make", "quarto-rater", "RESULTS_DATE=2002-01-01"], cwd=tmp_path, env=env, check=True)



def test_overlap_benchmark_accepts_a_classifier_receipt_without_direct_scoring(tmp_path):
    read = production_helpers()["read_classifier_receipt"]
    date = "2001-02-03"
    folder = tmp_path / "MIMIC tabular data/prior runs"
    folder.mkdir(parents=True)
    path = folder / f"{date} classifier_run_manifest.json"
    record = {"stage": "classifier", "results_date": date, "git": {"dirty": False, "commit": "1" * 40},
              "annotation_benchmark": {"status": "disabled"}, "outputs": {"canonical_output_sha256": "a" * 64}}
    path.write_text(json.dumps(record))
    assert read(tmp_path, date) == (record, hashlib.sha256(path.read_bytes()).hexdigest())
