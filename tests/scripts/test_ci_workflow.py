from __future__ import annotations

import json
from pathlib import Path
from typing import Any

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
    assert typecheck["name"] == "Pyright / ${{ matrix.group }}"
    assert "continue-on-error" not in typecheck
    assert typecheck["strategy"]["fail-fast"] is False
    groups = typecheck["strategy"]["matrix"]["include"]
    roots = [root for group in groups for root in json.loads(group["roots"])]
    project = (_WORKFLOW_PATH.parents[2] / "pyrightconfig.json").read_text()
    config = json.loads("\n".join(line for line in project.splitlines() if not line.lstrip().startswith("//")))
    assert sorted(roots) == sorted(config["include"])
    assert _step(typecheck, "Pyright")["env"]["ROOTS"] == "${{ matrix.roots }}"
    check = _step_run(typecheck, "Pyright")
    assert '{"extends":"./pyrightconfig.json","include":%s}' in check
    assert "pyright --project .ci-pyright.json --threads --stats" in check
    assert "pyright==1.1.414" in _step_run(typecheck, "Install dependencies")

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
    assert full_pytest["name"] == "Full pytest (non-blocking) / ${{ matrix.shard }}"
    assert full_pytest["continue-on-error"] is True

    assert _step_run(jobs["test"], "Run API tests") == "python -m pytest tests/api -q --durations=20"

    assert "test-vision" not in jobs


def test_cancel_only_superseded_pr_runs() -> None:
    workflow = yaml.safe_load(_WORKFLOW_PATH.read_text())
    assert workflow["concurrency"] == {
        "group": "ci-${{ github.event.pull_request.number || github.run_id }}",
        "cancel-in-progress": "${{ github.event_name == 'pull_request' }}",
    }


def test_offline_suite_runs_all_pairs_even_after_failure() -> None:
    job = yaml.safe_load(_WORKFLOW_PATH.read_text())["jobs"]["test-full"]
    assert _step(job, "Prepare offline video fixture tools")["if"] == "matrix.shard == 1"
    assert job["strategy"] == {"fail-fast": False, "matrix": {"shard": list(range(6))}}
    assert _step_run(job, "Run full suite (excluding browser/vision/live)") == (
        "python scripts/ci_offline.py ${{ matrix.shard }}"
    )


def test_operator_lock_is_checked_separately() -> None:
    job = yaml.safe_load(_WORKFLOW_PATH.read_text())["jobs"]["operator-lock"]
    assert "continue-on-error" not in job
    command = _step_run(job, "Verify isolated operator environment")
    assert "git diff --exit-code -- requirements.operator-cookies.lock.txt" in command
    assert "uv pip sync requirements.operator-cookies.lock.txt" in command
    assert "uv pip check" in command
    assert "inspect.signature(chrome_cookies).bind(" in command
