from unittest.mock import patch

from scripts import ci_timing


def run(attempts=1):
    return {
        "head_sha": "a" * 40,
        "run_attempt": attempts,
        "status": "completed",
        "conclusion": "success",
        "html_url": "https://github.com/therealityreport/trr-backend/actions/runs/1",
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:02:00Z",
    }


def job(job_id, attempt=1):
    return {
        "id": job_id,
        "name": f"test {job_id}",
        "run_attempt": attempt,
        "status": "completed",
        "conclusion": "success",
        "started_at": "2026-01-01T00:01:00Z",
        "completed_at": "2026-01-01T00:01:50Z",
    }


def test_retries_parallel_jobs_and_pagination(capsys):
    pages = [
        run(2),
        {"total_count": 3, "jobs": [dict(job(1), conclusion="failure")]},
        {"total_count": 3, "jobs": [job(2, 2), job(3, 2)]},
    ]
    with patch.object(ci_timing, "api", side_effect=pages) as api:
        assert ci_timing.report("1")
    assert api.call_args.args == ("1/jobs?filter=all&per_page=100&page=2",)
    output = capsys.readouterr().out
    assert "a" * 40 in output
    assert "120s" in output
    assert "attempt 1 test 1: failure 50s" in output
    assert "total runner minutes" in output
    assert "2.50" in output


def test_partial_jobs_and_missing_attempt(capsys):
    unfinished = dict(job(1), status="queued", conclusion=None, started_at=None, completed_at=None)
    with patch.object(ci_timing, "api", side_effect=[run(2), {"total_count": 2, "jobs": [unfinished, job(2)]}]):
        assert not ci_timing.report("1")
    output = capsys.readouterr().out
    assert "queued unknown" in output
    assert "partial runner minutes" in output
    assert "0.83" in output


def test_cli_continues_after_failed_lookup(capsys):
    with (
        patch("sys.argv", ["ci_timing.py", "8", "1"]),
        patch.object(ci_timing, "api", side_effect=[OSError("offline"), run(), {"total_count": 1, "jobs": [job(1)]}]),
    ):
        assert ci_timing.main() == 1
    result = capsys.readouterr()
    assert "Run 8" in result.err
    assert "latest=success" in result.out
