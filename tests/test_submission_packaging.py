"""Exercise the notebook's submission builder with synthetic upstream workbooks.

Failure cases cover missing methods workbooks, stale or unlabelled rater inputs,
direct-only results on the overlap route, and damage to a previous valid bundle.
"""

import hashlib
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


def write_rater(path, selected, requested, discrepancy):
    book = Workbook()
    book.remove(book.active)
    for name in COMMON_RATER_SHEETS:
        sheet = book.create_sheet(name)
        sheet.append(["metric", "value"])
        if name == "matched_denominators":
            for value in selected:
                sheet.append(["benchmark_source", value])
            sheet.append(["benchmark_source_requested", requested])
    if discrepancy:
        sheet = book.create_sheet("prevalence_discrepancy")
        sheet.append(["category", "discrepancy_pp"])
        sheet.append(["Respiratory", 1.25])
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
                    pd.DataFrame({"category": ["Synthetic"]}).to_excel(writer, sheet_name=sheet, index=False)
        else:
            path.write_bytes(b"synthetic unchanged source")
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
    with pytest.raises(ValueError, match="Restricted"):
        builder(tmp_path)
    assert sealed_files(bundle) == previous
