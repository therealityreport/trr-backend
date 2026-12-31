# Backend CI

## Check a commit before pushing

Use Python 3.11 with the backend dependencies in `.venv`, Git, Gitleaks 8.30.1 and uv.
From the backend root, warm the pinned Ruff tool once and fetch the target branch.

```sh
uvx ruff@0.17.8 --version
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
  The offline marker excludes browser, vision and live tests. The broad check runs serial pytest
  groups to isolate PostgreSQL fixtures and reply transport timing from unrelated tests. The last group
  collects everything outside those groups, including new directories.
- Git's common directory holds local success receipts in `trr-pre-push/`. A pytest hit requires the
  same base and tip, hook bytes, test command, controlled environment, interpreter, platform and installed
  package versions and origins. Use `--fresh` after editing an installed dependency in place or changing
  external tools. No local receipt affects GitHub.

## Compare GitHub runs

Pull requests and main run the API suite, environment and dependency checks, Pyright, Ruff, Python 3.12
canary, Modal lock checks and full offline suite. The separate Secret Scan also runs weekly. New PR
revisions cancel superseded CI for that PR. Main runs remain independent. The full offline suite runs in six parallel jobs, each
with two pytest processes and separate caches. The slow worker shutdown module uses complementary
filters. Other ingestion tests and scripts have dedicated processes. Remaining files are balanced
using recorded durations and source sizes. Keep discovery in sync with `pytest.ini`. Both processes
finish and report logs and timings. Either failure fails the step. The jobs retain their advisory
status, with fail-fast disabled so every partition reports. Both blocking Pyright jobs inherit the same project settings and exclusions.
The CI contract test checks that their roots cover each project include exactly once. The separate operator lock check uses a fresh environment without browser data.

The [main run after #209](https://github.com/therealityreport/trr-backend/actions/runs/52895395289)
took 340 seconds including queue time and 10.30 aggregate runner minutes. The offline job took
333 seconds and passed 9,987 tests. Compare the sum of passed and skipped counts across all lanes.
The shutdown filters also report each other's cases as deselected, so raw deselection totals overlap.

The [first parallel run](https://github.com/therealityreport/trr-backend/actions/runs/52906405166)
took 160 seconds and 13.77 runner minutes. After fixing stale finalization mocks and installing
video tools only for the ingestion fixture, the [next run](https://github.com/therealityreport/trr-backend/actions/runs/52907668466)
took 130 seconds and 11.53 runner minutes. Both passed 9,994 offline tests with 1,318 skipped.
Pyright accounted for 122 seconds of the second run, prompting the split into two jobs.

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

### First comparison after the change

| CI event | Baseline elapsed | After elapsed | Baseline runner minutes | After runner minutes |
| --- | ---: | ---: | ---: | ---: |
| [PR #208](https://github.com/therealityreport/trr-backend/actions/runs/52880383876) | 522 s | 319 s | 12.95 | 9.73 |
| [Main after merge](https://github.com/therealityreport/trr-backend/actions/runs/52881200694) | 568 s | 344 s | 13.90 | 10.87 |

Both December 31 runs passed 9,986 offline tests with 1,318 skipped and 176 deselected.
The December 28 main baseline passed 9,975, with the same skip and deselection counts.
The separate Secret Scan used 20 seconds on the PR and 48 seconds on main after the change.
These are single observations across different commits. The runners and cache state can vary.
On the local CI commit the installed hook took 3.47 s, then 1.23 s for an identical Git input with
pytest reuse. Neither run exercised the broad fallback.

### Updating dependencies

Use Python 3.11.18 as pinned in `.python-version` and uv 0.14.0. The patched Soup Sieve package
requires at least Python 3.11.5. The Python 3.12 canary remains separate. Reproduce each lock with
the command on its second line. Keep the operator cookie packages outside the backend environment.
When updating Ruff, warm its new version and compare the installed hook with the previous tracked
version before replacing it. Never overwrite a custom hook.

### Early 3.11 patches

Python 3.11.0 through 3.11.4 cannot install the patched Soup Sieve release. Use a separate
interpreter for the backend on those hosts. Leave the system Python and any older environments intact.
Choose a new environment path if the example already exists.

```sh
uv venv --python 3.11.18 .venv-patched
uv pip sync --python .venv-patched/bin/python requirements.lock.txt
uv pip check --python .venv-patched/bin/python
```
