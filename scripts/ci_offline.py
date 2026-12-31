"""Run one pair of disjoint offline pytest partitions on a GitHub runner."""

from __future__ import annotations

import argparse
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Lock

OUTPUT_LOCK = Lock()
SHUTDOWN = Path("tests/ingestion/test_local_worker_shutdown.py")
PAIR = "test_abort_guard and ([control] or [activity])"
# Spread the slowest files in the remaining suite across separate processes.
# Approximate seconds from the visible top 20 calls in main run 52895395289.
HOT = {
    "test_instagram_scraper_public_graphql.py": 13,
    "test_admin_person_images.py": 10,
    "test_instagram_comments_scrapling_retry.py": 9,
    "test_twitter_rate_limiting.py": 9,
    "test_social_control_plane_imports.py": 9,
    "test_preview_direct_connections.py": 7,
    "test_socials_season_analytics.py": 5,
    "test_admin_operation_registry.py": 4,
}


def partitions(paths: list[Path]) -> list[list[Path]]:
    groups: list[list[Path]] = [[] for _ in range(12)]
    weights = [0.0] * 12
    remaining = []
    for path in sorted(paths):
        if path == SHUTDOWN:
            groups[0].append(path)
            groups[1].append(path)
        elif path.parent.is_relative_to("tests/ingestion"):
            groups[2].append(path)
        elif path.parent.is_relative_to("tests/scripts"):
            groups[3].append(path)
        else:
            remaining.append(path)

    # Use source size as a proxy for unmeasured work, with stable path tie breaks.
    for path in sorted(remaining, key=lambda p: (-HOT.get(p.name, 0), -p.stat().st_size)):
        lane = min(range(4, 12), key=weights.__getitem__)
        groups[lane].append(path)
        weights[lane] += HOT.get(path.name, 0) + path.stat().st_size / 100_000
    return groups


def run_lane(lane: int, paths: list[Path], directory: Path) -> int:
    command = [
        sys.executable,
        "-m",
        "pytest",
        *map(str, sorted(paths)),
        "-q",
        "--durations=20",
        "-m",
        "not browser and not vision and not live",
        "-o",
        f"cache_dir={directory}/cache-{lane}",
    ]
    if lane < 2:
        command.extend(["-k", PAIR if lane == 0 else f"not ({PAIR})"])
    start = time.monotonic()
    log = directory / f"{lane}.log"
    with log.open("wb") as stream:
        result = subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT, check=False)
    elapsed = time.monotonic() - start
    with OUTPUT_LOCK:
        print(f"::group::Offline pytest {lane} ({len(paths)} files, {elapsed:.1f}s, exit {result.returncode})")
        print(log.read_text(errors="replace"))
        print("::endgroup::")
    return result.returncode


def run_job(index: int) -> int:
    groups = partitions(list(Path("tests").rglob("test_*.py")))
    lanes = (2 * index, 2 * index + 1)
    if any(not groups[lane] for lane in lanes):
        raise RuntimeError(f"Empty pytest partition in job {index}")
    with tempfile.TemporaryDirectory() as directory, ThreadPoolExecutor(max_workers=2) as pool:
        tasks = [pool.submit(run_lane, lane, groups[lane], Path(directory)) for lane in lanes]
        statuses = [task.result() for task in tasks]
    return int(any(statuses))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("index", type=int, choices=range(6))
    sys.exit(run_job(parser.parse_args().index))
