"""Exercise the notebook's submission builder with synthetic upstream workbooks.

Failure cases cover missing methods workbooks, stale or unlabelled rater inputs,
direct-only results on the overlap route, and damage to a previous valid bundle.
"""

import ast
import hashlib
import json
import os
from io import BytesIO
import re
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Iterable

import pandas as pd
import pytest
from openpyxl import Workbook, load_workbook

from test_analysis_core import ANALYSIS_NOTEBOOK


CLASSIFIER = "NLP_Classifier_Supplement_Tables.xlsx"
RATER = "Rater_Benchmark_Supplement_Tables.xlsx"
MANIFEST = "submission_assets_manifest.csv"
COMMON_RATER_SHEETS = (
    "grouped_mapping", "matched_denominators", "headline_metrics", "set_agreement_ci",
    "per_category_metrics", "per_category_ci", "confusion_canonical", "confusion_grouped",
    "grouped_confusion_key", "benchmark_notes",
)


HEADERS = json.loads((Path(__file__).parent / "fixtures/submission_sheet_headers.json").read_text())
DATE = "2002-03-04"
HANDOFF_HASH = hashlib.sha256(b"verified classified handoff").hexdigest()


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def classifier_path(root, date=DATE):
    return root / "MIMIC tabular data/prior runs" / f"{date} classifier_run_manifest.json"


def rater_path(root):
    return root / "artifacts/qa/rater_agreement/R3_vs_NLP_run_manifest.json"


def receipts(root, selected="annotation_direct", classifier_date=DATE, rater_date=DATE):
    classifier = classifier_path(root, classifier_date)
    classifier.parent.mkdir(parents=True, exist_ok=True)
    identity = {"dirty": False, "commit": "c" * 40}
    classifier.write_text(json.dumps({
        "stage": "classifier", "results_date": classifier_date, "git": identity,
        "outputs": {"canonical_output_sha256": HANDOFF_HASH,
                    "nlp_classifier_supplement_tables_path": f"Results/{classifier_date}/{CLASSIFIER}",
                    "nlp_classifier_supplement_tables_sha256": digest(root / CLASSIFIER)},
    }))
    rater = rater_path(root)
    rater.parent.mkdir(parents=True, exist_ok=True)
    rater.write_text(json.dumps({
        "stage": "rater", "results_date": rater_date, "git": {"dirty": False, "commit": "b" * 40},
        "inputs": {"benchmark_source": selected, "classifier_source": {
            "classifier_results_date": classifier_date, "classifier_commit": identity["commit"],
            "classifier_receipt_sha256": digest(classifier), "canonical_output_sha256": HANDOFF_HASH,
        }},
        "cohort_overlap_join_audit": {"key_strategy": "hadm_id", "matched_rows": 1, "coverage_status": "ok"},
        "outputs": {"rater_benchmark_supplement_tables_path": f"Results/{rater_date}/{RATER}",
                    "rater_benchmark_supplement_tables_sha256": digest(root / RATER)},
    }))


def write_rater(path, selected, requested, discrepancy):
    book = Workbook()
    book.remove(book.active)
    for name in COMMON_RATER_SHEETS:
        sheet = book.create_sheet(name)
        sheet.append(HEADERS[name])
        if name == "matched_denominators":
            for value in selected:
                sheet.append(["benchmark_source", value])
            sheet.append(["benchmark_source_requested", requested])
    if discrepancy:
        sheet = book.create_sheet("prevalence_discrepancy")
        sheet.append(HEADERS[sheet.title])
        values = {"category": "Respiratory", "discrepancy_pp": 1.25, "cohort_overlap_status": "completed"}
        sheet.append([values.get(column) for column in HEADERS[sheet.title]])
    book.create_sheet("disagreement_examples").append(["hadm_id"])
    book.save(path)


@pytest.fixture
def builder(tmp_path):
    # Use actual selection, conversion, validation and publication code. Figure
    # inputs are covered by the governed replay; this fixture needs only tables.
    text = ANALYSIS_NOTEBOOK.read_text()
    code = text[text.index("SUBMISSION_ASSET_DIRNAME ="):text.index("def build_submission_manifest(")]
    ctx = dict(
        Path=Path, pd=pd, re=re, shutil=shutil, subprocess=subprocess, tempfile=tempfile,
        os=os, json=json, hashlib=hashlib, BytesIO=BytesIO, WORK_DIR=tmp_path,
        RESULTS_DATE=DATE, analysis_input_sha256=HANDOFF_HASH,
        Iterable=Iterable, load_workbook=load_workbook, OUTPUT_DIR=tmp_path,
        CANONICAL_NLP_FILENAME="synthetic.xlsx", ANALYSIS_QA_DIR=tmp_path / "qa",
        analysis_export_registry={}, register_export=lambda **kw: None,
        display_path=str, quiet_unlink=lambda p, **kw: p.unlink(missing_ok=True),
        VERBOSE_RENDER=False,
    )
    exec(compile(code, str(ANALYSIS_NOTEBOOK), "exec"), ctx)
    ctx["SUBMISSION_LABEL_TO_FIGURE_KEY"] = {}
    for spec in ctx["build_submission_asset_allowlist"]():
        path = tmp_path / spec["source_filename"]
        if path.name == RATER:
            write_rater(path, ["annotation_direct"], "auto", True)
        elif spec["conversion"] == "selected_sheets":
            with pd.ExcelWriter(path) as writer:
                for sheet in ctx["SUBMISSION_SHEETS"][path.name]:
                    pd.DataFrame(columns=HEADERS[sheet]).to_excel(writer, sheet_name=sheet, index=False)
        else:
            path.write_bytes(b"synthetic unchanged source")
    receipts(tmp_path)
    return ctx["build_submission_asset_bundle"]


def sealed_files(bundle):
    return {p.name: hashlib.sha256(p.read_bytes()).digest() for p in bundle.iterdir()}


@pytest.mark.parametrize("selected,requested", [
    ("annotation_direct", "auto"), ("annotation_direct", "annotation_direct"),
    ("cohort_overlap", "auto"), ("cohort_overlap", "cohort_overlap"),
])
def test_bundle_uses_recorded_selected_benchmark(tmp_path, builder, selected, requested, monkeypatch):
    monkeypatch.setenv("RATER_BENCHMARK_SOURCE", "cohort_overlap" if selected == "annotation_direct" else "annotation_direct")
    direct = selected == "annotation_direct"
    write_rater(tmp_path / RATER, [selected], requested, direct)
    receipts(tmp_path, selected)
    builder(tmp_path)
    bundle = tmp_path / "submission_assets"
    manifest = pd.read_csv(bundle / MANIFEST).set_index("file_name")
    assert {"Appendix_1_Validation.xlsx", "Appendix_1_Classifier.xlsx"} <= set(manifest.index)
    caption = manifest.loc["Appendix_1_Validation.xlsx", "intended_caption"].lower()
    assert ("discrepanc" in caption) == direct
    if not direct:
        assert "overlap" in caption
    with pd.ExcelFile(bundle / "Appendix_1_Validation.xlsx") as appendix:
        assert set(appendix.sheet_names) == set(COMMON_RATER_SHEETS) | ({"prevalence_discrepancy"} if direct else set())
        assert appendix.parse("matched_denominators").set_index("metric").loc["benchmark_source", "value"] == selected
        if direct:
            assert appendix.parse("prevalence_discrepancy").discrepancy_pp.tolist() == [1.25]


@pytest.mark.parametrize("missing", [(RATER,), (CLASSIFIER,), (CLASSIFIER, RATER)])
def test_missing_appendices_cannot_publish_or_replace_bundle(tmp_path, builder, missing):
    bundle = tmp_path / "submission_assets"
    builder(tmp_path)
    previous = sealed_files(bundle)
    for name in missing:
        (tmp_path / name).unlink()
    with pytest.raises(FileNotFoundError) as caught:
        builder(tmp_path)
    assert all(name in str(caught.value) for name in missing)
    assert sealed_files(bundle) == previous
    bundle.rename(tmp_path / "previous")
    with pytest.raises(FileNotFoundError):
        builder(tmp_path)
    assert not (bundle / MANIFEST).exists()


@pytest.mark.parametrize("selected,requested,discrepancy", [
    ([], "auto", True), (["auto"], "auto", True),
    (["annotation_direct", "cohort_overlap"], "auto", True),
    (["annotation_direct"], "cohort_overlap", True),
    (["cohort_overlap"], "auto", True), (["annotation_direct"], "auto", False),
])
def test_inconsistent_rater_artifact_preserves_valid_bundle(tmp_path, builder, selected, requested, discrepancy):
    bundle = tmp_path / "submission_assets"
    builder(tmp_path)
    previous = sealed_files(bundle)
    write_rater(tmp_path / RATER, selected, requested, discrepancy)
    receipts(tmp_path)
    with pytest.raises(ValueError, match="benchmark_source|prevalence_discrepancy"):
        builder(tmp_path)
    assert sealed_files(bundle) == previous


def test_failed_aggregate_conversion_preserves_the_previous_bundle(tmp_path, builder):
    builder(tmp_path)
    bundle = tmp_path / "submission_assets"
    previous = sealed_files(bundle)
    book = load_workbook(tmp_path / CLASSIFIER)
    book["prototype_metadata"]["A1"] = "hadm_id"
    book.save(tmp_path / CLASSIFIER)
    book.close()
    receipts(tmp_path)
    with pytest.raises(ValueError, match="(?i)restricted|header|column|schema"):
        builder(tmp_path)
    assert sealed_files(bundle) == previous


@pytest.mark.parametrize("defect", ["chief_complaint_raw", "segment_text", "missing", "duplicate", "blank"])
def test_verified_workbook_with_invalid_columns_preserves_bundle(tmp_path, builder, defect):
    builder(tmp_path)
    bundle = tmp_path / "submission_assets"
    old = sealed_files(bundle)
    book = load_workbook(tmp_path / RATER)
    sheet = book["headline_metrics"]
    if defect == "missing":
        sheet.delete_cols(1)
    else:
        index = sheet.max_column + 1
        sheet.cell(1, index, None if defect == "blank" else sheet["A1"].value if defect == "duplicate" else defect)
        sheet.cell(2, index, "synthetic test value")
    book.save(tmp_path / RATER)
    book.close()
    receipts(tmp_path)  # Authenticated producer bytes must still satisfy the publication schema.
    with pytest.raises(ValueError, match="(?i)header|column|schema"):
        builder(tmp_path)
    assert sealed_files(bundle) == old


@pytest.mark.parametrize("defect", ["classifier sheet", "rater estimate", "classifier receipt", "handoff", "mode", "rater date"])
def test_producer_substitution_rejected_before_publication(tmp_path, builder, defect):
    builder(tmp_path)
    bundle = tmp_path / "submission_assets"
    old = sealed_files(bundle)
    if defect in {"classifier sheet", "rater estimate"}:
        path = tmp_path / (CLASSIFIER if defect == "classifier sheet" else RATER)
        book = load_workbook(path)
        if path.name == RATER:
            sheet = book["prevalence_discrepancy"]
            sheet.cell(2, HEADERS[sheet.title].index("discrepancy_pp") + 1, 37.5)
        else:
            book["classifier_config"].append(["model_revision", "different"])
        book.save(path)
        book.close()
    elif defect == "classifier receipt":
        path = classifier_path(tmp_path)
        path.write_text(path.read_text() + "\n")
    elif defect == "handoff":
        builder.__globals__["analysis_input_sha256"] = "a" * 64
    elif defect == "mode":
        receipts(tmp_path, selected="cohort_overlap")
    else:
        receipts(tmp_path, rater_date="2001-01-01")
    with pytest.raises(ValueError, match="(?i)sha-256|digest|handoff|receipt|benchmark_source|producer"):
        builder(tmp_path)
    assert sealed_files(bundle) == old


@pytest.mark.parametrize("stage", ["classifier", "rater"])
def test_sealed_legacy_receipt_and_workbook_are_both_required(tmp_path, builder, monkeypatch, stage):
    earlier = "2001-01-01"
    if stage == "rater":
        # Sealed, pre-status rater sheets carry the measured count in the private receipt.
        wb = load_workbook(tmp_path / RATER)
        for name in ("headline_metrics", "prevalence_discrepancy"):
            wb[name].delete_cols(HEADERS[name].index("cohort_overlap_status") + 1)
        wb.save(tmp_path / RATER)
        wb.close()
    receipts(tmp_path, classifier_date=earlier, rater_date=earlier)
    monkeypatch.setenv("ANALYSIS_RATER_RESULTS_DATE", earlier)
    path = classifier_path(tmp_path, earlier) if stage == "classifier" else rater_path(tmp_path)
    workbook = CLASSIFIER if stage == "classifier" else RATER
    value = json.loads(path.read_text())
    field = "nlp_classifier_supplement_tables_sha256" if stage == "classifier" else "rater_benchmark_supplement_tables_sha256"
    del value["outputs"][field]
    path.write_text(json.dumps(value))
    if stage == "classifier":
        rater = rater_path(tmp_path)
        data = json.loads(rater.read_text())
        data["inputs"]["classifier_source"]["classifier_receipt_sha256"] = digest(path)
        rater.write_text(json.dumps(data))
    packet = tmp_path / "sealed"
    packet.mkdir()
    sums = packet / "SHA256SUMS.txt"
    entries = [f"{digest(path)}  {path.relative_to(tmp_path)}",
               f"{digest(tmp_path / workbook)}  Results/{earlier}/{workbook}"]
    sums.write_text("\n".join(entries) + "\n")
    monkeypatch.setenv(f"ANALYSIS_{stage.upper()}_ACCEPTANCE_ROOT", str(packet))
    builder(tmp_path)
    old = sealed_files(tmp_path / "submission_assets")
    for index in (0, 1):
        changed = entries.copy()
        changed[index] = "0" * 64 + changed[index][64:]
        sums.write_text("\n".join(changed) + "\n")
        with pytest.raises(ValueError, match="(?i)sha-256|receipt|digest"):
            builder(tmp_path)
        assert sealed_files(tmp_path / "submission_assets") == old


def test_classifier_manifest_records_the_closed_workbook(tmp_path):
    notebook = ANALYSIS_NOTEBOOK.with_name("Hypercap CC NLP Classifier.qmd")
    chunks = re.findall(r"```\{python\}\n(.*?)```", notebook.read_text(), re.S)
    nodes = ast.parse("\n".join(chunks)).body
    outputs = next(n.value for n in nodes if isinstance(n, ast.Assign)
                   and ast.unparse(n.targets[0]) == "stage_manifest['outputs']")
    fields = dict(zip([k.value for k in outputs.keys], outputs.values, strict=True))
    path = tmp_path / CLASSIFIER
    Workbook().save(path)
    expr = ast.Expression(fields["nlp_classifier_supplement_tables_sha256"])
    assert eval(compile(expr, str(notebook), "eval"), {"classifier_supplement_tables_path": path,
                                                       "_sha256": digest}) == digest(path)
