from __future__ import annotations

import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest

from scripts import ci_offline


def test_partition_covers_current_and_future_paths_once(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    paths = [ci_offline.SHUTDOWN, Path("tests/scripts/test_check.py"), Path("tests/ingestion/test_other.py")]
    paths.extend(Path(f"tests/new/subdir/test_{i}.py") for i in range(18))
    paths.append(Path("tests/test_root.py"))
    for path in paths:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("pass")
    groups = ci_offline.partitions(paths)
    assert groups == ci_offline.partitions(paths[::-1])
    assert groups[:4] == [[paths[0]], [paths[0]], [paths[2]], [paths[1]]]
    assert all(groups)
    assert Counter(path for group in groups for path in group) == Counter([*paths, ci_offline.SHUTDOWN])


@pytest.mark.parametrize("failed", [None, 0, 1])
def test_both_processes_report_and_propagate_failure(failed, monkeypatch, capsys):
    commands = {}

    def fake_run(command, *, stdout, stderr, check):
        expression = command[command.index("-k") + 1]
        lane = int(expression.startswith("not "))
        commands[lane] = command
        stdout.write(f"output {lane}\n".encode())
        return subprocess.CompletedProcess(command, int(lane == failed))

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert ci_offline.run_job(0) == int(failed is not None)
    output = capsys.readouterr().out
    for lane, expression in enumerate([ci_offline.PAIR, f"not ({ci_offline.PAIR})"]):
        command = commands[lane]
        assert command[-2:] == ["-k", expression]
        assert command[command.index("-m", 2) + 1] == "not browser and not vision and not live"
        assert f"output {lane}" in output
    assert commands[0][-3] != commands[1][-3]


def test_shutdown_split_matches_only_the_two_parameter_ids():
    # The shared test function name also contains "activity".
    output = subprocess.check_output(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", str(ci_offline.SHUTDOWN), "-k", ci_offline.PAIR],
        text=True,
    )
    ids = [line.rsplit("[", 1)[-1] for line in output.splitlines() if "::test_" in line]
    assert sorted(ids) == ["activity]", "control]"]
