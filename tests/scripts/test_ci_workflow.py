from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

_WORKFLOW_PATH = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "ci.yml"


def _step(job: dict[str, Any], name: str) -> dict[str, Any]:
    for step in job["steps"]:
        if step.get("name") == name:
            return step
    raise AssertionError(f"Missing CI step: {name}")


def _step_run(job: dict[str, Any], name: str) -> str:
    return str(_step(job, name)["run"])


def test_ci_enforces_the_selected_v4_backend_contract() -> None:
    workflow = yaml.safe_load(_WORKFLOW_PATH.read_text(encoding="utf-8"))
    jobs = workflow["jobs"]

    typecheck = jobs["typecheck"]
    assert typecheck["name"] == "Pyright"
    assert "continue-on-error" not in typecheck
    assert _step_run(typecheck, "Pyright") == "pyright"

    py312_canary = jobs["test-py312-canary"]
    assert py312_canary["continue-on-error"] is True
    assert _step(py312_canary, "Set up Python")["with"]["python-version"] == "3.12"

    lint = jobs["lint"]
    assert lint["name"] == "Ruff (changed files, forward-only)"
    changed_files = _step_run(lint, "Determine changed Python files")
    assert "git diff --name-only --diff-filter=ACMR" in changed_files
    assert _step_run(lint, "Ruff check (changed files only)") == (
        "printf '%s' \"$CHANGED_PY_FILES\" | xargs -r uvx ruff@0.17.8 check"
    )
    assert _step_run(lint, "Ruff format check (changed files only)") == (
        "printf '%s' \"$CHANGED_PY_FILES\" | xargs -r uvx ruff@0.17.8 format --check"
    )

    modal_locks = jobs["modal-locks"]
    assert modal_locks["name"] == "Modal lockfile freshness (non-blocking)"
    assert modal_locks["continue-on-error"] is True
    assert 'uv pip compile "$infile" --python-version 3.11.18 "$@" -o "$lockfile"' in _step_run(
        modal_locks, "Verify lean/browser/vision lockfile freshness"
    )

    full_pytest = jobs["test-full"]
    assert full_pytest["name"] == "Full pytest (non-blocking)"
    assert full_pytest["continue-on-error"] is True

    assert _step_run(jobs["test"], "Run API tests") == "python -m pytest tests/api -q --durations=20"

    assert "test-vision" not in jobs


def test_cancel_only_superseded_pr_runs() -> None:
    workflow = yaml.safe_load(_WORKFLOW_PATH.read_text())
    assert workflow["concurrency"] == {
        "group": "ci-${{ github.event.pull_request.number || github.run_id }}",
        "cancel-in-progress": "${{ github.event_name == 'pull_request' }}",
    }


@pytest.mark.parametrize("failed_lane", ["none", "slow", "rest"])
def test_offline_suite_reports_both_partitions(tmp_path: Path, failed_lane: str) -> None:
    job = yaml.safe_load(_WORKFLOW_PATH.read_text())["jobs"]["test-full"]
    script = _step_run(job, "Run full suite (excluding browser/vision/live)")
    stub = """
    python() {
      echo "$@"
      [[ "$*" != *"pytest-$failed_lane" ]]
    }
    """
    result = subprocess.run(
        ["bash", "-eo", "pipefail", "-c", stub + script],
        env={"RUNNER_TEMP": str(tmp_path), "failed_lane": failed_lane},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == int(failed_lane != "none")
    flags = "-q --durations=20 -m not browser and not vision and not live -o cache_dir="
    assert f"-m pytest tests/ingestion tests/scripts {flags}{tmp_path}/pytest-slow" in result.stdout
    assert (
        f"-m pytest tests --ignore=tests/ingestion --ignore=tests/scripts {flags}{tmp_path}/pytest-rest"
        in result.stdout
    )
