"""Report GitHub Actions job durations for TRR-Backend."""

import argparse
import json
import subprocess
import sys
from datetime import datetime

REPO = "therealityreport/trr-backend"


def api(path):
    result = subprocess.run(
        ["gh", "api", f"repos/{REPO}/actions/runs/{path}"],
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    return json.loads(result.stdout)


def seconds(start, end):
    return int((datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds())


def report(run_id):
    run = api(run_id)
    state = run["conclusion"] or run["status"]
    attempts = run["run_attempt"]
    complete = run["status"] == "completed"
    elapsed = f"{seconds(run['created_at'], run['updated_at'])}s" if complete else "pending"
    print(f"{run['html_url']} {run['head_sha']} latest={state} attempts={attempts}")
    print(f"  creation to last update (includes queue and retry gaps): {elapsed}")
    total = 0
    page = 1
    seen = set()
    observed = set()
    while True:
        data = api(f"{run_id}/jobs?filter=all&per_page=100&page={page}")
        for job in data["jobs"]:
            if job["id"] in seen:
                raise ValueError("jobs changed during pagination")
            seen.add(job["id"])
            observed.add(job["run_attempt"])
            outcome = job["conclusion"] or job["status"]
            if outcome == "skipped":
                duration = "0s"
            elif job["started_at"] and job["completed_at"] and job["status"] == "completed":
                elapsed_job = seconds(job["started_at"], job["completed_at"])
                if elapsed_job < 0:
                    raise ValueError("invalid job timestamps")
                total += elapsed_job
                duration = f"{elapsed_job}s"
            else:
                complete = False
                duration = "unknown"
            print(f"  attempt {job['run_attempt']} {job['name']}: {outcome} {duration}")
        if len(seen) >= data["total_count"]:
            break
        if not data["jobs"]:
            raise ValueError("missing jobs")
        page += 1
    complete = complete and observed == set(range(1, attempts + 1))
    label = "total" if complete else "partial"
    print(f"  {label} runner minutes (parallel jobs added, before billing rules, no USD): {total / 60:.2f}")
    return complete


def main():
    parser = argparse.ArgumentParser(
        description=f"Read {REPO} run timings with authenticated gh. Text output only.",
        epilog="Example: python scripts/ci_timing.py 123 456. Exit 0 complete, 1 incomplete, 2 usage.",
    )
    parser.add_argument("runs", nargs="+", type=int, help="positive GitHub Actions run ID")
    args = parser.parse_args()
    if min(args.runs) <= 0:
        parser.error("run IDs must be positive")
    failed = False
    for run_id in args.runs:
        try:
            if not report(str(run_id)):
                failed = True
        except (OSError, subprocess.SubprocessError, KeyError, ValueError, TypeError) as exc:
            print(f"Run {run_id}: {exc}. Check gh auth status and run access.", file=sys.stderr)
            failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
