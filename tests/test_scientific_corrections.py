"""Regressions for private benchmark identity, sparse classes and source validity."""
from __future__ import annotations

import ast
import hashlib
import io
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from sklearn.metrics import f1_score

from hypercap_cc_nlp import rater_core


ROOT = Path(__file__).resolve().parents[1]


def notebook_functions(notebook, names):
    chunks = re.findall(r"```\{python\}\n(.*?)```", (ROOT / notebook).read_text(), re.S)
    nodes = [n for n in ast.parse("\n".join(chunks)).body if isinstance(n, ast.FunctionDef) and n.name in names]
    ns = dict(pd=pd, np=np, BOOTSTRAP_SEED=20260607, canonical_label_for_code=str, hashlib=hashlib, io=io)
    exec(compile(ast.Module(nodes, type_ignores=[]), notebook, "exec"), ns)
    return ns


@pytest.mark.parametrize("implementation", ["reference", "notebook"])
def test_sparse_class_f1_and_paired_bootstrap(implementation):
    names = ["per_category_prf", "bootstrap_per_category_prf_cis", "_nan_quantiles"]
    funcs = vars(rater_core) if implementation == "reference" else notebook_functions("Rater Agreement Analysis.qmd", names)
    gold = [{"miss", "good", "mixed", "disjoint"}, {"mixed"}, set()]
    pred = [{"good", "mixed"}, {"disjoint"}, {"extra", "mixed"}]
    cats = ["miss", "extra", "good", "mixed", "disjoint", "absent"]
    points = funcs["per_category_prf"](gold, pred, cats).set_index("category_code")
    for cat in cats:
        expected = f1_score([cat in row for row in gold], [cat in row for row in pred], zero_division=np.nan)
        np.testing.assert_allclose(points.loc[cat, "f1"], expected)
    ci = funcs["bootstrap_per_category_prf_cis"](gold, pred, cats, n_boot=40).set_index(["category_code", "metric"])
    assert ci.loc[("absent", "f1"), "defined_draws"] == 0
    assert 0 < ci.loc[("miss", "f1"), "defined_draws"] < 40
    assert ci.loc[("miss", "f1"), "ci_high"] == 0
    with pytest.raises(ValueError):
        funcs["per_category_prf"](gold, pred[:-1], cats)


@pytest.mark.parametrize("implementation", ["reference", "notebook"])
def test_direct_benchmark_admission_alignment(implementation):
    names = ["build_annotation_direct_join", "normalize_join_keys", "validate_required_columns",
             "_validate_unique_keys", "_anti_join_keys"]
    funcs = vars(rater_core) if implementation == "reference" else notebook_functions("Rater Agreement Analysis.qmd", names)
    direct = funcs["build_annotation_direct_join"]
    ref = pd.DataFrame({"hadm_id": [13, 11], "annotation_row_id": [1, 2]})
    prediction = pd.DataFrame({"hadm_id": [11, 13], "annotation_row_id": [2, 1], "answer": ["B", "A"]})
    matched, _, _, audit = direct(ref, prediction)
    assert matched.answer.tolist() == ["A", "B"]
    assert audit["key_columns"] == ["hadm_id"] and matched.annotation_row_id.tolist() == [1, 2]
    for invalid in ([11, 11], [11, None], [11, 12]):
        with pytest.raises(ValueError):
            direct(ref, prediction.assign(hadm_id=invalid))
    with pytest.raises(ValueError):
        direct(ref, prediction.iloc[:1])


def test_benchmark_workbook_bytes_are_bound_to_classifier_receipt(tmp_path):
    read = notebook_functions("Rater Agreement Analysis.qmd", ["read_verified_sheet"])["read_verified_sheet"]
    path = tmp_path / "scored.xlsx"
    pd.DataFrame({"hadm_id": [2, 1]}).to_excel(path, index=False)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    assert read(path, 0, digest).hadm_id.tolist() == [2, 1]
    pd.DataFrame({"hadm_id": [3, 1]}).to_excel(path, index=False)
    with pytest.raises(ValueError, match="SHA-256"):
        read(path, 0, digest)


def test_procedure_status_inventory_fails_on_unverified_status():
    validate = notebook_functions("MIMICIV_hypercap_EXT_cohort.qmd", ["validate_imv_procedure_statuses"])["validate_imv_procedure_statuses"]
    valid = pd.Series(["Stopped", "Paused", "FinishedRunning", "FinishedRunning"])
    assert validate(valid) == {"FinishedRunning": 2, "Paused": 1, "Stopped": 1}
    for unverified in ["Rewritten", "Cancelled", None]:
        with pytest.raises(ValueError):
            validate(pd.concat([valid, pd.Series([unverified])]))


def test_classifier_load_is_immutable_local_and_untrusted():
    source = (ROOT / "Hypercap CC NLP Classifier.qmd").read_text()
    assert "048ad4491de0fb4e2695bfe4705da67caf4804b8" in source
    assert "local_files_only=True" in source and "trust_remote_code=False" in source
    assert '"spacy_model_version"' in source and '"model_files_sha256"' in source
