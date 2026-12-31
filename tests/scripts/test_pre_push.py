from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from scripts import pre_push as gate


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.chdir(tmp_path)
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    gate.git("init", "-q", "-b", "main")
    gate.git("config", "user.name", "Test")
    gate.git("config", "user.email", "test@example.invalid")
    return tmp_path


def write(root: Path, name: str, data: str = "") -> Path:
    file = root / name
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(data)
    return file


def commit() -> str:
    gate.git("add", ".")
    gate.git("commit", "-qm", "fixture")
    return gate.git("rev-parse", "HEAD")


def test_preserves_hooks_and_refuses_custom_paths(repo: Path) -> None:
    other = write(repo, ".git/hooks/pre-commit", "keep")
    hook = write(repo, ".git/hooks/pre-push", "keep")
    with pytest.raises(SystemExit, match="Kept existing"):
        gate.install()
    assert hook.read_text() == other.read_text() == "keep"
    hook.unlink()
    hook.symlink_to(repo / "missing")
    with pytest.raises(SystemExit, match="Kept existing"):
        gate.install()
    assert hook.is_symlink()
    hook.unlink()
    gate.git("config", "core.hooksPath", "other")
    with pytest.raises(SystemExit, match="Custom hooks"):
        gate.install()
    assert not hook.exists()
    gate.git("config", "--unset", "core.hooksPath")
    gate.install()
    gate.install()
    assert os.access(hook, os.X_OK)
    assert other.read_text() == "keep"


def test_multiple_updates_new_branch_deletion_and_missing_history(repo: Path) -> None:
    zero = "0" * 40
    write(repo, "README.md")
    base = commit()
    gate.git("update-ref", "refs/remotes/origin/main", base)
    write(repo, "a")
    first = commit()
    write(repo, "b")
    second = commit()
    lines = [f"a {first} a {zero}", f"b {second} b {first}", f"(delete) {zero} c {base}"]
    assert gate.ranges(lines + lines, "origin") == [(base, first), (first, second)]
    with pytest.raises(subprocess.CalledProcessError):
        gate.ranges(lines, "unknown")
    with pytest.raises(ValueError):
        gate.ranges(["bad input"], "origin")


def test_union_and_broad_fallback(tmp_path: Path) -> None:
    for name in ("docs/note.md", "tests/api/test_a.py", "api/a.py", "tests/other/test_b.py", "pytest.ini"):
        write(tmp_path, name)
    assert gate.select_tests(tmp_path, ["docs/note.md"]) == []
    assert gate.select_tests(tmp_path, ["tests/api/test_a.py", "api/a.py", "tests/other/test_b.py"]) == [
        "tests/api",
        "tests/other/test_b.py",
    ]
    for path in ("pytest.ini", "tests/api/test_removed.py", "trr_backend/ingestion/unknown.py"):
        assert gate.select_tests(tmp_path, ["api/a.py", path]) == ["tests"]


def test_snapshot_checks_secrets_every_time_and_reuses_only_success(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(repo, ".gitleaks.toml")
    write(repo, "scripts/check_repo_hygiene.py")
    base = commit()
    file = write(repo, "tests/test_space here.py", "def test_ok(): assert True")
    tip = commit()
    file.write_text("dirty")
    calls: list[tuple[str, ...]] = []
    exit_code = 1
    real_run = subprocess.run

    def spy(args, **options):
        if args[0] in ("gitleaks", "uvx") or "pytest" in args:
            calls.append(tuple(args))
            assert (options["cwd"] / file.relative_to(repo)).read_text().startswith("def test_ok")
            if "pytest" in args and exit_code and args[-1] != "tests":
                raise subprocess.CalledProcessError(exit_code, args)
            return subprocess.CompletedProcess(args, 0)
        return real_run(args, **options)

    monkeypatch.setattr(subprocess, "run", spy)
    with pytest.raises(subprocess.CalledProcessError):
        gate.check(base, tip)
    exit_code = 0
    gate.check(base, tip)
    gate.check(base, tip)
    assert sum("pytest" in args for args in calls) == 2
    assert (
        sum(args[0] == "gitleaks" and "--redact" in args and f"--log-opts=-m {base}..{tip}" in args for args in calls)
        == 3
    )
    assert sum(args[0] == "uvx" and args[-1] == "tests/test_space here.py" for args in calls) == 6
    exit_code = 5
    monkeypatch.setenv("LANG", "C" if os.getenv("LANG") != "C" else "POSIX")
    gate.check(base, tip)
    assert sum("pytest" in args for args in calls) == 4
    assert calls[-1][-1] == "tests"
    assert file.read_text() == "dirty"


def test_broad_groups_cover_each_file_exactly_once(tmp_path: Path) -> None:
    files = [
        "tests/ingestion/test_parallel_reply_transport.py",
        "tests/ingestion/test_comments.py",
        "tests/ingestion_engine_eval/test_fenced_adapter.py",
        "tests/repositories/test_reddit_capture_postgres.py",
        "tests/repositories/test_new.py",
        "tests/new_area/test_new.py",
    ]
    for file in files:
        write(tmp_path, file)
    groups = gate.offline_groups(tmp_path)
    for file in files:
        owners = [
            target
            for target, *options in groups
            if (file == target or file.startswith(target + "/"))
            and not any(file.startswith(option.removeprefix("--ignore=")) for option in options)
        ]
        assert len(owners) == 1, (file, owners)
    assert groups[-1][0] == "tests"
