"""Production audit entry points must reject redirected writes before touching a snapshot."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
MAKE = shutil.which("make")
DATE = "2002-03-04"
HANDOFF = Path("MIMIC tabular data/MIMICIV all with CC.xlsx")
STAGES = ["quarto-cohort", "quarto-classifier", "quarto-rater", "quarto-analysis"]


@pytest.fixture
def audit_checkout(tmp_path):
    work = tmp_path / "fresh checkout"
    snapshot = tmp_path / "accepted"
    (work / "scripts").mkdir(parents=True)
    (snapshot / HANDOFF.parent).mkdir(parents=True)
    (snapshot / HANDOFF).write_bytes(b"preserved handoff")
    shutil.copy(ROOT / "scripts/run_pipeline_audit.py", work / "scripts")
    (work / ".env").write_text(f"WORK_DIR='{work}'\n")
    # Run the real audit recipes and runner, with recording stand-ins for external stages.
    recipes = (ROOT / "Makefile").read_text()
    for target in ["lint", "test", "numbers-check-live", *STAGES]:
        recipes += f'\n{target}:\n\t@"{sys.executable}" record.py $@ "$(RESULTS_DATE)" "$(RESULTS_DIR)"\n'
    (work / "Makefile").write_text(recipes)
    (work / "record.py").write_text(
        "import json, os, sys\n"
        "from pathlib import Path\n"
        "from dotenv import load_dotenv\n"
        "load_dotenv('.env')\n"
        "with Path('calls.jsonl').open('a') as f:\n"
        "    print(json.dumps([*sys.argv[1:], os.getenv('WORK_DIR')]), file=f)\n"
    )
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    uv = stubs / "uv"
    uv.write_text(f'#!/bin/sh\n[ "$1" = run ] && [ "$2" = python ] || exit 8\nshift 2\nexec "{sys.executable}" "$@"\n')
    uv.chmod(0o755)
    for name, source in {"gcloud": "#!/bin/sh\nexit 1\n", "spacy.py": "def load(name): return None\n"}.items():
        stub = stubs / name
        stub.write_text(source)
        stub.chmod(0o755)
    env = {
        "PATH": f"{stubs}{os.pathsep}{os.environ['PATH']}",
        "PYTHONPATH": os.pathsep.join(map(str, (stubs, ROOT / "src"))),
        "ACCEPTED_SNAPSHOT_ROOT": str(snapshot),
        "RESULTS_DATE": DATE,
    }
    return work, snapshot, env


def invoke(work, env, entry):
    args = [MAKE, "quarto-pipeline-audit"] if entry == "make" else [
        sys.executable, "scripts/run_pipeline_audit.py", "--run-id", "fixture", "--consistency-check",
    ]
    return subprocess.run(args, cwd=work, env=env, capture_output=True, text=True, timeout=60)


def inventory(root):
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in root.rglob("*") if p.is_file()}


@pytest.mark.parametrize("entry", ["make", "python"])
@pytest.mark.parametrize("mistake", ["dotenv", "inherited_root", "masked_date", "used_date", "invalid_date", "linked_handoff", "hardlinked_handoff", "linked_qa"])
def test_unsafe_audit_never_starts_or_changes_evidence(audit_checkout, entry, mistake):
    work, snapshot, env = audit_checkout
    if mistake == "dotenv":
        (work / ".env").write_text(f"WORK_DIR='{snapshot}'\n")
    elif mistake == "inherited_root":
        env["WORK_DIR"] = str(snapshot)
    elif mistake in {"masked_date", "used_date"}:
        (work / "Results" / DATE).mkdir(parents=True)
        if mistake == "masked_date":
            env["RESULTS_DIR"] = "Results/decoy"
    elif mistake == "invalid_date":
        env["RESULTS_DATE"] = "../outside"
    elif mistake == "hardlinked_handoff":
        (work / HANDOFF.parent).mkdir()
        os.link(snapshot / HANDOFF, work / HANDOFF)
    elif mistake == "linked_handoff":
        (work / HANDOFF.parent).mkdir()
        (work / HANDOFF).symlink_to(snapshot / HANDOFF)
    else:
        (snapshot / "qa").mkdir()
        (work / "artifacts").mkdir()
        (work / "artifacts/qa").symlink_to(snapshot / "qa", target_is_directory=True)
    before = inventory(snapshot)
    result = invoke(work, env, entry)
    assert result.returncode != 0
    assert not (work / "calls.jsonl").exists(), result.stdout
    assert not (work / "debug/pipeline_audit").exists()
    assert inventory(snapshot) == before
    assert any(label in result.stderr for label in ("WORK_DIR", "RESULTS_DIR", "RESULTS_DATE", "Results", "MIMIC tabular data", "artifacts/qa"))


@pytest.mark.parametrize("entry", ["make", "python"])
def test_audit_binds_nested_make_and_records_stage_destinations(audit_checkout, entry):
    work, snapshot, env = audit_checkout
    # An independently invoked Python runner can inherit command-line overrides
    # from a parent Make even when these values aren't separate env variables.
    if entry == "python":
        env["MAKEFLAGS"] = " -- WORK_DIR=/stale RESULTS_DIR=Results/decoy RESULTS_DATE=2000-01-02"
    before = inventory(snapshot)
    result = invoke(work, env, entry)
    calls = [json.loads(line) for line in (work / "calls.jsonl").read_text().splitlines()]
    stages = [row for row in calls if row[0] in STAGES]
    assert [row[0] for row in stages] == STAGES * (2 if entry == "python" else 1), result.stdout
    for _, date, output, effective_root in stages:
        assert date == DATE
        assert (work / output).resolve() == work / "Results" / DATE
        assert Path(effective_root) == work
    if entry == "make":
        historical = [row for row in calls if row[0] == "numbers-check-live"]
        assert len(historical) == 1
        assert Path(historical[0][2]) == snapshot / "Results/2026-08-25"
    assert inventory(snapshot) == before


@pytest.mark.parametrize("entry", ["make", "python"])
@pytest.mark.parametrize("stage", ["cohort", "classifier", "analysis"])
def test_receipt_alone_reserves_its_date(audit_checkout, entry, stage):
    work, _, env = audit_checkout
    path = work / HANDOFF.parent / "prior runs" / f"{DATE} {stage}_run_manifest.json"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"original producer receipt")
    failed = invoke(work, env, entry)
    assert failed.returncode != 0 and path.name in failed.stderr
    assert not (work / "calls.jsonl").exists()
    assert not (work / "Results" / DATE).exists()
    assert path.read_bytes() == b"original producer receipt"
    invoke(work, {**env, "RESULTS_DATE": "2002-03-05"}, entry)
    assert (work / "calls.jsonl").exists()
    assert path.read_bytes() == b"original producer receipt"
