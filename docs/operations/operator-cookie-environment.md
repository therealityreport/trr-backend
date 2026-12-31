# Operator Chrome cookie environment

The Instagram and SocialBlade helpers use [an exact upstream pycookiecheat revision](https://github.com/n8henrie/pycookiecheat/blob/6139fec25e88fe2f2ea46d14ec70766389e8e99d/pyproject.toml) that supports cryptography 50. The published 0.8.0 package still requires 43. The operator lock resolves 50.0.2 without overriding package metadata. Keep the operator environment separate from the API, workers and Modal images.

Use Git and uv from the backend root. Create a fresh directory if an older environment already exists, and use that same path for all commands. Existing environments retain their old packages until rebuilt.

```sh
uv venv --python 3.11.18 .venv-operator-cookies
uv pip sync --python .venv-operator-cookies/bin/python requirements.operator-cookies.lock.txt
uv pip check --python .venv-operator-cookies/bin/python
.venv-operator-cookies/bin/python scripts/modal/refresh_instagram_cookies_from_chrome.py --help
.venv-operator-cookies/bin/python scripts/socials/repair_socialblade_auth.py --help
```

The two `--help` commands check entrypoint availability without extracting cookies or contacting providers. Run an actual repair only within its existing authorization and confirmed Chrome account/profile requirements. Invoke the scripts directly with the operator interpreter; existing Make targets may select the runtime `.venv`.

The operator input includes both extractors' requests, Playwright, Scrapling and Modal dependencies. For an authorized repair that needs Playwright's browser fallback, install its browser in this environment using `.venv-operator-cookies/bin/python -m playwright install chromium`. Scrapling's browser setup may also be required by its selected fetcher; follow the existing browser procedure. Package import checks alone do not establish browser binary, keychain access, Chrome database compatibility or a valid account session.

Instagram remains validation-only by default. Local writes, Modal secret pushes, deployment and remote verification keep their existing explicit stage controls. SocialBlade retains its validation and Cloudflare-block handling. Missing extraction dependencies return a setup diagnostic before cookie extraction; the SocialBlade setup-error path does not attempt a live health probe. Both diagnostics direct operators to this separate environment.

Review changes to the Git pin, including the source and build metadata. Package registry audits cannot independently identify fixes in unpublished commits. Switch back to a released wheel when its declared dependencies support the patched floor. CI checks reproducibility, dependency consistency and the extractor signature without opening a profile.

## Lock maintenance

Generate each runtime lock from its own input, preserving existing pins unless a minimum forces an update:

```sh
uv pip compile requirements.in --python-version 3.11.18 --python-platform x86_64-manylinux_2_28 -o requirements.lock.txt
uv pip compile requirements.modal.lean.in --python-version 3.11.18 --python-platform x86_64-manylinux_2_28 -o requirements.modal.lean.lock.txt
uv pip compile requirements.modal.browser.in --python-version 3.11.18 --python-platform x86_64-manylinux_2_28 -o requirements.modal.browser.lock.txt
uv pip compile requirements.modal.vision.in --python-version 3.11.18 --python-platform x86_64-manylinux_2_28 --index-strategy unsafe-best-match -o requirements.modal.vision.lock.txt
uv pip compile requirements.operator-cookies.in --python-version 3.11.18 --python-platform x86_64-manylinux_2_28 -o requirements.operator-cookies.lock.txt
```

The vision input retains the official PyTorch CPU index and its coordinated torch/torchvision pins. Do not combine the operator lock with the runtime locks. Validate changes in disposable environments, rerun the affected existing JWT/media/Modal/operator tests, and query every exact lane pin against current advisories. A changed lock prepares a source candidate; it does not update the active local environment or deployed Modal images.

Primary extractor contract: [pycookiecheat 0.8.0 on PyPI](https://pypi.org/project/pycookiecheat/0.8.0/). Runtime cryptography 49 still matched [GHSA-g6cj-pr64-35w5](https://github.com/advisories/GHSA-g6cj-pr64-35w5), fixed in 50.0.0; the runtime floor accounts for that refreshed advisory.
