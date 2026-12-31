#!/usr/bin/env python3
"""Check outgoing backend commits in an isolated snapshot. No network fetch or source edits."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

OFFLINE = "not browser and not vision and not live"
RUFF = ["uvx", "--offline", "ruff@0.17.8"]
CI_TESTS = ["tests/scripts/test_ci_workflow.py", "tests/scripts/test_pre_push.py", "tests/scripts/test_ci_timing.py"]
# Explicit mappings only. Missing tests, removals and unclassified inputs widen the check.
LANES = {
    "api": "tests/api",
    "trr_backend/ingestion": "tests/ingestion",
    "trr_backend/socials": "tests/socials",
    "trr_backend/repositories": "tests/repositories",
    "trr_backend/integrations": "tests/integrations",
    "trr_backend/services": "tests/services",
    "trr_backend/media": "tests/media",
}


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], encoding="utf-8", errors="surrogateescape").rstrip("\n")


def install() -> None:
    if subprocess.run(["git", "config", "--get", "core.hooksPath"], stdout=subprocess.DEVNULL).returncode != 1:
        raise SystemExit("Custom hooks path or unreadable config. Keep your hooks and chain scripts/pre_push.py hook.")
    hook = Path(git("rev-parse", "--git-path", "hooks/pre-push"))
    data = Path(__file__).read_bytes()
    hook.parent.mkdir(exist_ok=True)
    # Expose only a complete executable. link() never replaces an existing entry, including a dangling symlink.
    with tempfile.TemporaryDirectory(dir=hook.parent) as temp:
        source = Path(temp) / "pre-push"
        source.write_bytes(data)
        source.chmod(0o755)
        try:
            os.link(source, hook)
        except FileExistsError:
            if hook.is_symlink() or not hook.is_file() or hook.read_bytes() != data or not os.access(hook, os.X_OK):
                raise SystemExit(f"Kept existing {hook}. Review it and chain the check manually.") from None
    print(f"Verified {hook}")


def select_tests(root: Path, paths: list[str]) -> list[str]:
    selected: set[str] = set()
    for path in paths:
        file = root / path
        if not file.is_file() or file.is_symlink():
            return ["tests"]
        if path == "README.md" or (path.startswith("docs/") and path.endswith(".md")):
            continue
        if path in {"scripts/pre_push.py", "scripts/ci_timing.py", ".github/workflows/ci.yml"}:
            selected.update(CI_TESTS)
        elif path.startswith("tests/") and file.match("test_*.py"):
            selected.add(path)
        else:
            lane = next((tests for prefix, tests in LANES.items() if path.startswith(prefix + "/")), None)
            if not lane or not path.endswith(".py") or file.name == "__init__.py":
                return ["tests"]
            selected.add(lane)
    if any(not (root / item).exists() for item in selected):
        return ["tests"]
    return sorted(item for item in selected if not any(item.startswith(other + "/") for other in selected))


def ranges(lines: list[str], remote: str) -> list[tuple[str, str]]:
    result: list[tuple[str, str]] = []
    for line in lines:
        _, local, _, old = line.split()
        if not all(re.fullmatch("[0-9a-f]{40}", oid) for oid in (local, old)):
            raise ValueError("Unexpected pre-push object ID")
        if not int(local, 16):
            continue
        tip = git("rev-parse", "--verify", f"{local}^{{commit}}")
        if not int(old, 16):
            if not re.fullmatch(r"[\w.-]+", remote):
                raise ValueError("Push to a named remote with a fetched main branch")
            old = git("rev-parse", "--verify", f"refs/remotes/{remote}/main^{{commit}}")
        base = git("merge-base", old, tip)
        if (base, tip) not in result:
            result.append((base, tip))
    return result


def fingerprint(python: str, base: str, tip: str, commands: list[list[str]], env: dict[str, str]) -> str:
    probe = (
        "import importlib.metadata as m, sys, platform; "
        "print(sys.version, platform.platform(), sorted("
        "(d.name,d.version,d.read_text('direct_url.json') or '') for d in m.distributions()))"
    )
    versions = subprocess.check_output([python, "-I", "-c", probe], env=env)
    inputs = json.dumps([base, tip, commands, env], sort_keys=True).encode()
    return hashlib.sha256(inputs + versions + Path(__file__).read_bytes()).hexdigest()


def offline_groups(root: Path) -> list[list[str]]:
    # Keep database fixtures and timing-sensitive transport tests out of unrelated
    # pytest sessions. Run sequentially to avoid contention on developer machines.
    paths = [
        "tests/repositories/test_reddit_capture_postgres.py",
        "tests/ingestion/test_parallel_reply_transport.py",
        "tests/ingestion_engine_eval",
        "tests/ingestion",
    ]
    groups = []
    ignores = []
    for path in paths:
        if (root / path).exists():
            groups.append([path, *ignores])
            ignores.append(f"--ignore={path}")
    return [*groups, ["tests", *ignores]]


def check(base: str, tip: str, *, fresh: bool = False) -> None:
    start = time.monotonic()
    if git("rev-parse", "--is-shallow-repository") != "false":
        raise ValueError("Fetch full history before pushing")
    common = Path(git("rev-parse", "--git-common-dir")).resolve()
    venv = next((p for p in (Path.cwd() / ".venv", common.parent / ".venv") if (p / "bin/python").exists()), None)
    python = str(venv / "bin/python") if venv else sys.executable
    env = {k: os.environ[k] for k in ("PATH", "HOME", "LANG", "TMPDIR", "UV_CACHE_DIR") if k in os.environ}
    env.update(RUFF_NUM_THREADS="2", PYTHONNOUSERSITE="1", TRR_TEST_DISABLE_DOTENV="1")
    paths = git("diff", "--no-renames", "--name-only", "-z", base, tip).split("\0")[:-1]
    print(f"pre-push {base[:10]}..{tip[:10]} ({len(paths)} paths)", file=sys.stderr, flush=True)
    with tempfile.TemporaryDirectory(prefix="trr-pre-push-") as tmp:
        root = Path(tmp) / "trr-backend"

        def run(*args: str) -> None:
            subprocess.run(args, cwd=root, env=env, check=True)

        # Never test a dirty working tree or accidentally forward Git's hook environment into the clone.
        subprocess.run(["git", "clone", "-q", "--shared", "--no-checkout", ".", str(root)], check=True, env=env)
        run("git", "checkout", "-q", "--detach", tip)
        run("gitleaks", "git", "--redact", "--no-banner", "--config=.gitleaks.toml", f"--log-opts=-m {base}..{tip}")
        run("git", "diff", "--check", base, tip)
        run(python, "scripts/check_repo_hygiene.py")
        tests = select_tests(root, paths)
        files = [p for p in paths if p.endswith(".py") and (root / p).is_file() and not (root / p).is_symlink()]
        for i in range(0, len(files), 80):
            batch = files[i : i + 80]
            run(*RUFF, "check", "--", *batch)
            run(*RUFF, "format", "--check", "--", *batch)
        if tests:
            prefix = [python, "-m", "pytest", "-q", "-m", OFFLINE]
            broad = [[*prefix, *group] for group in offline_groups(root)]
            commands = broad if tests == ["tests"] else [[*prefix, *tests]]
            key = fingerprint(python, base, tip, commands, env)
            receipt = common / "trr-pre-push" / key
            if not fresh and receipt.is_file() and receipt.read_bytes() == key.encode():
                print("Reused passed pytest for this range and environment.", file=sys.stderr)
            else:
                receipt.parent.mkdir(mode=0o700, exist_ok=True)
                receipt.unlink(missing_ok=True)
                print("Running " + " ".join(tests), file=sys.stderr, flush=True)
                try:
                    for command in commands:
                        run(*command)
                except subprocess.CalledProcessError as error:
                    if error.returncode != 5 or tests == ["tests"]:
                        raise
                    # A marker-only file can collect zero offline tests. Do not count it as a pass.
                    print("No related offline tests collected. Running all offline tests.", file=sys.stderr)
                    for command in broad:
                        run(*command)
                receipt.write_text(key)
    print(f"pre-push passed in {time.monotonic() - start:.2f}s", file=sys.stderr)


def main() -> None:
    if Path(__file__).name == "pre-push":
        updates = ranges(sys.stdin.readlines(), sys.argv[1])
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        commands = parser.add_subparsers(required=True, dest="mode")
        commands.add_parser("install", help="Install a copy without overwriting existing hooks")
        hook = commands.add_parser("hook", help="Read Git pre-push records from stdin")
        hook.add_argument("remote")
        hook.add_argument("url", nargs="?")
        manual = commands.add_parser("check", help="Check committed HEAD against its merge base with origin/main")
        manual.add_argument("--base", default="origin/main")
        manual.add_argument("--fresh", action="store_true", help="Ignore prior pytest success")
        args = parser.parse_args()
        if args.mode == "install":
            install()
            return
        if args.mode == "check":
            base = git("rev-parse", "--verify", "--end-of-options", args.base + "^{commit}")
            check(git("merge-base", base, "HEAD"), git("rev-parse", "HEAD"), fresh=args.fresh)
            return
        updates = ranges(sys.stdin.readlines(), args.remote)
    for base, tip in updates:
        check(base, tip)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        sys.exit(f"pre-push blocked: {exc}")
