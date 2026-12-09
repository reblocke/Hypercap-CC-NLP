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
    names = {"validation_prevalence_discrepancy", "read_direct_classifier_receipt"}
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
