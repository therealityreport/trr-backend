# Backend CI

## Check a commit before pushing

Use Python 3.11 with the backend dependencies in `.venv`, Git, Gitleaks 8.30.1 and uv.
From the backend root, warm the pinned Ruff tool once and fetch the target branch.

```sh
uvx ruff@0.17.4 --version
git fetch origin main
.venv/bin/python scripts/pre_push.py check --base origin/main
.venv/bin/python scripts/pre_push.py install
```

The last command installs a standalone copy in Git's default hooks directory, shared by linked worktrees.
It leaves other hooks alone, accepts an identical executable and refuses custom hook paths or an existing different hook.
Review the installed copy before replacing it after updates. To keep your own hook, feed the same Git input
records to each check, including `python3 scripts/pre_push.py hook "$@"`, and propagate failures.
Run the manual check with `--fresh` to ignore cached pytest success.

The manual command checks committed HEAD. Git supplies each tip and previous remote object to the hook.
For new branches, the hook uses the named remote's fetched main branch. Fetch missing history first.
The check blocks on missing tools, unknown bases, shallow history or a failed command. It skips deletions
of whole refs and checks each distinct outgoing range in a temporary local clone, including when your
checkout is dirty. Only push trusted code. Tests execute with your local permissions.

- Every attempt runs redacted Gitleaks over the commit range, including intermediate commits, then
  `git diff --check`, tracked-file hygiene and pinned Ruff lint and formatting on changed Python files.
- Markdown under `docs/` and the root README need no pytest run. Changed test modules select themselves.
  CI tooling selects the CI contract tests. Known Python packages select their test directories.
  Unmapped inputs, removed files, missing targets or empty test selections fall back to all offline tests.
  The offline marker excludes browser, vision and live tests.
- Git's common directory holds local success receipts in `trr-pre-push/`. A pytest hit requires the
  same base and tip, hook bytes, test command, controlled environment, interpreter, platform and installed
  package versions and origins. Use `--fresh` after editing an installed dependency in place or changing
  external tools. No local receipt affects GitHub.

## Compare GitHub runs

Pull requests and main run the API suite, environment and dependency checks, Pyright, Ruff, Python 3.12
canary, Modal lock checks and full offline suite. The separate Secret Scan also runs weekly. New PR
revisions cancel superseded CI for that PR. Main runs remain independent. The full offline job runs
ingestion and scripts in parallel with their exact complement on one runner. Both processes finish and
report logs and timings. Either failure fails the step. The job retains its existing advisory status.

With authenticated `gh`, supply the numeric IDs from the Actions URLs, including separate workflows
when comparing total usage.

```sh
.venv/bin/python scripts/ci_timing.py 52319390268 52319722150
```

On December 28, 2026 the [PR](https://github.com/therealityreport/trr-backend/actions/runs/52319390268)
and [main](https://github.com/therealityreport/trr-backend/actions/runs/52319722150) CI runs took
522 and 568 seconds, respectively. The six Linux jobs used 12.95 and 13.90 runner minutes.
The offline job alone took 513 and 561 seconds. Four shutdown cases took 63 seconds on main and two
Modal checks took another 26. Those waits motivated the split. Compare with the same workflow and event,
check the SHA, individual step outcomes and combined test counts, and account for cache and runner variation.
Elapsed time includes queue and retry gaps. Runner minutes sum job durations across attempts before billing
rules. They exclude other workflows unless supplied separately. This report does not estimate dollars.
