#!/usr/bin/env python3
"""Run end-to-end pipeline audit with reproducibility and drift checks."""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from dotenv import dotenv_values


def _bootstrap_src_path() -> None:
    root = Path(__file__).resolve().parents[1]
    src = root / "src"
    if str(src) not in sys.path:
        sys.path.insert(0, str(src))


_bootstrap_src_path()

from hypercap_cc_nlp.pipeline_audit import (  # noqa: E402
    build_audit_report,
    collect_run_manifest,
    compute_metric_drift,
    load_and_validate_artifacts,
    resolve_stage_commands,
    resolve_baseline_metrics,
    run_pipeline_with_logs,
    run_preflight_checks,
    scan_logs_for_findings,
    write_audit_summary_markdown,
)
from hypercap_cc_nlp.workflow_contracts import cohort_qa_dir  # noqa: E402


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check-destinations", action="store_true",
        help="Check write isolation and date freshness, then exit before creating audit outputs.",
    )
    parser.add_argument(
        "--baseline",
        default="latest",
        help="Baseline for drift comparison: latest or YYYY-MM-DD.",
    )
    parser.add_argument(
        "--strictness",
        default="fail_on_key_anomalies",
        choices=("fail_on_key_anomalies",),
        help="Audit strictness policy.",
    )
    parser.add_argument(
        "--pipeline-mode",
        default="quarto",
        choices=("quarto",),
        help="Execution mode for stage commands.",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Optional run identifier (defaults to UTC timestamp).",
    )
    parser.add_argument(
        "--consistency-check",
        action="store_true",
        help="Also run make quarto-pipeline after stage-isolated execution.",
    )
    return parser.parse_args()


def audit_results_directory(work_dir: Path) -> Path:
    """Resolve the same write root, date and dated directory the notebooks use."""
    snapshot_value = os.getenv("ACCEPTED_SNAPSHOT_ROOT")
    if not snapshot_value or not Path(snapshot_value).expanduser().is_dir():
        raise ValueError("Set ACCEPTED_SNAPSHOT_ROOT to the preserved snapshot directory.")
    snapshot = Path(snapshot_value).expanduser().resolve()
    if work_dir.is_relative_to(snapshot) or snapshot.is_relative_to(work_dir):
        raise ValueError("WORK_DIR and ACCEPTED_SNAPSHOT_ROOT must be separate physical trees.")

    # load_dotenv() in the notebooks gives the process environment precedence.
    configured_root = os.environ.get("WORK_DIR", dotenv_values(work_dir / ".env").get("WORK_DIR"))
    if configured_root is not None and Path(configured_root).expanduser().resolve() != work_dir:
        raise ValueError("WORK_DIR must resolve to the audit checkout. Check the environment and .env.")

    label = os.environ.get("RESULTS_DATE", date.today().isoformat())
    try:
        parsed = date.fromisoformat(label)
    except ValueError:
        raise ValueError("RESULTS_DATE must be a calendar date in YYYY-MM-DD format.") from None
    if label != parsed.isoformat() or label == "2026-08-25":
        raise ValueError("RESULTS_DATE must be a fresh YYYY-MM-DD date other than the historical baseline.")
    destination = work_dir / "Results" / label
    actual = Path(os.environ.get("RESULTS_DIR", str(destination))).expanduser().resolve()
    if actual != destination:
        raise ValueError(f"RESULTS_DIR must resolve to the checkout's Results/{label}.")
    if destination.exists() or destination.is_symlink():
        raise ValueError(f"Results/{label} already exists. Choose an unused RESULTS_DATE.")

    prior_runs = work_dir / "MIMIC tabular data" / "prior runs"
    for stage in ("cohort", "classifier", "analysis"):
        receipt = prior_runs / f"{label} {stage}_run_manifest.json"
        if receipt.exists() or receipt.is_symlink():
            raise ValueError(f"Producer receipt {receipt.name} already exists. Choose an unused RESULTS_DATE.")

    # Fixed-name handoffs and QA files are written independently of RESULTS_DATE.
    # Directory links, individual linked files, and shared hard links defeat isolation.
    for name in ("MIMIC tabular data", "artifacts/qa", "debug", "Annotation/Full Annotations/Agreement Metrics"):
        directory = work_dir / name
        if directory.resolve() != directory:
            raise ValueError(f"Linked audit output directory: {name}")
        for path in directory.rglob("*"):
            if path.is_symlink() or (path.is_file() and path.stat().st_nlink > 1):
                raise ValueError(f"Linked audit output: {path.relative_to(work_dir)}")
    return destination


def main() -> int:
    args = _parse_args()
    work_dir = Path.cwd().resolve()
    run_id = args.run_id or datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    if run_id in {".", ".."} or Path(run_id).name != run_id:
        raise SystemExit("--run-id must be a single directory name.")
    try:
        destination = audit_results_directory(work_dir)
    except ValueError as error:
        raise SystemExit(str(error)) from None
    if args.check_destinations:
        return 0

    audit_dir = work_dir / "debug" / "pipeline_audit" / run_id
    if audit_dir.exists():
        raise SystemExit(f"Audit run ID already exists: {run_id}")
    # Reserve the checked date before starting any stage, including concurrent retries.
    destination.mkdir(parents=True, exist_ok=False)
    os.environ.update(
        WORK_DIR=str(work_dir),
        RESULTS_DATE=destination.name,
        RESULTS_DIR=str(destination.relative_to(work_dir)),
    )
    logs_dir = audit_dir / "logs"
    audit_dir.mkdir(parents=True, exist_ok=False)

    pre_run_qa_summary: dict | None = None
    qa_path = cohort_qa_dir(work_dir) / "qa_summary.json"
    if qa_path.exists():
        try:
            pre_run_qa_summary = json.loads(qa_path.read_text())
        except json.JSONDecodeError:
            pre_run_qa_summary = None

    manifest = collect_run_manifest(work_dir, run_id)
    manifest["pipeline_mode"] = args.pipeline_mode
    preflight_findings = run_preflight_checks(work_dir)
    baseline_info = resolve_baseline_metrics(
        work_dir,
        args.baseline,
        pre_run_qa_summary=pre_run_qa_summary,
    )
    # Explicit assignments take precedence over command-line overrides in inherited MAKEFLAGS.
    destinations = ' WORK_DIR="$WORK_DIR" RESULTS_DATE="$RESULTS_DATE" RESULTS_DIR="$RESULTS_DIR"'
    stage_commands = tuple(
        (name, command + destinations) for name, command in resolve_stage_commands(args.pipeline_mode)
    )
    consistency_command = "make quarto-pipeline" + destinations
    pipeline_run = run_pipeline_with_logs(
        work_dir,
        logs_dir,
        stage_commands=stage_commands,
        run_consistency_check=args.consistency_check,
        consistency_command=consistency_command,
    )
    artifact_result = load_and_validate_artifacts(
        work_dir,
        run_started_at_utc=pipeline_run["started_utc"],
    )
    drift_df = compute_metric_drift(
        artifact_result["current_metrics"],
        baseline_info["metrics"],
    )
    log_findings_df = scan_logs_for_findings(pipeline_run["stages"])
    report = build_audit_report(
        run_id=run_id,
        manifest=manifest,
        pipeline_run=pipeline_run,
        preflight_findings=preflight_findings,
        artifact_result=artifact_result,
        drift_df=drift_df,
        log_findings_df=log_findings_df,
        strictness=args.strictness,
        baseline_info=baseline_info,
    )

    (audit_dir / "run_manifest.json").write_text(json.dumps(manifest, indent=2))
    (audit_dir / "audit_report.json").write_text(json.dumps(report, indent=2))
    drift_df.to_csv(audit_dir / "metric_drift.csv", index=False)
    log_findings_df.to_csv(audit_dir / "warnings_index.csv", index=False)
    write_audit_summary_markdown(report, audit_dir / "audit_summary.md")

    print(f"Pipeline audit status: {report['status']}")
    print(f"Audit directory: {audit_dir}")
    print(f"Findings summary: {report['summary']}")
    return 1 if report["status"] == "fail" else 0


if __name__ == "__main__":
    raise SystemExit(main())
