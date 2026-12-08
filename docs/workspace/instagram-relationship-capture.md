# Instagram relationship capture

Run the worker from `TRR-Backend`. Public mode uses direct HTTP without an
Instagram login, API key, paid provider, or browser.

```sh
.venv/bin/python -m scripts.socials.instagram.relationships_worker \
  jessesols anotherhandle --output relationship-capture.json
```

Positional inputs default to both directions. To collect outgoing follows, add
`--direction following` or supply a JSON batch with `--input`. JSON batches
default to outgoing follows and accept `usernames` and an optional `resultsLimit`.

```json
{"usernames": ["jessesols", "anotherhandle"], "resultsLimit": 1000}
```

```sh
.venv/bin/python -m scripts.socials.instagram.relationships_worker \
  --input batch.json --output first.json
```

### Resume a capture

Public mode commits the accepted rows, unused rows from the last page, and
the next cursor together in `OUTPUT.checkpoint/`. After an interruption, repeat
the command if it has yet to create the export. To continue a saved export,
pass the original checkpoint and a new output path.

```sh
.venv/bin/python -m scripts.socials.instagram.relationships_worker \
  --input batch.json --checkpoint first.json.checkpoint --output next.json
```

The checkpoint belongs to the same accounts, directions, and page size. Resumed
exports include the earlier accepted rows. `resultsLimit` or `--max-relationships`
sets the maximum new rows per account, direction, and invocation, up to 5,000.
`--max-pages` limits new source pages per account and direction. Completed snapshots
retain their observation times on resume. Use a new checkpoint for a fresh capture.

### Interpret the export

Each list reports `rows_collected`, `pages_fetched`, `reported_count`, `complete`,
and `can_resume`. A row includes the owner, related username, observation time,
and stable user ID when available. `can_resume` means a cursor or buffered page
is saved. The worker reports a stop reason when it cannot complete a list and
records the HTTP status when available. After a rate limit, wait for the
reported `retry_after_seconds` before continuing.

A positive pair result can come from any observed row. A negative result
requires a successful list response, usable pagination through the end, and
agreement with an exact profile count. A rounded count, inaccessible list, or
short final page leaves unobserved pairs unknown. Public mode exits with status
0 for complete results, 1 after writing an incomplete capture, and 130 after
an interruption.

On December 7, 2026, the public CLI read a following count of 191 for Adam
Wainwright. Instagram returned HTTP 401 for the list request. The export
recorded `authentication_required` and zero list pages. Live retrieval needs
an upstream source that serves following pages to anonymous HTTP clients.
The existing authenticated CLI mode is available via `--provider native`.

### Signed-in capture

`--provider native` sends the same list request with TRR's saved Instagram
session. It accepts account arguments or the same `--input` batch file, and
writes `"provider": "native"` in the export. It has no checkpoint, so it
rejects `--checkpoint`. It stops the remaining accounts after a rate limit or
a non-retryable failure, so one session failure does not repeat across the batch.
It also stops when the first two accounts both fail the profile lookup, and
records `profile_lookup_failing_check_saved_session`. That pattern usually means
the saved session is signed out; renew it before you run again.

Signed-in mode reads each profile ID and exact counts from the signed-out profile
page first, because TRR's signed-in profile query can fail while the list request
works. To renew the session from Chrome, pass the profile's display name, for
example `--chrome-profile "codex"`. An email that several profiles list resolves
to the profile whose primary account it is, and otherwise fails as ambiguous.

```sh
.venv/bin/python -m scripts.socials.instagram.relationships_worker \
  --provider native --input batch.json --output signed-in.json
```
