# Instagram relationship capture

Run the TRR worker from `TRR-Backend`. The default provider makes direct
anonymous HTTP requests. It runs without an Instagram account, API key, paid
provider or browser.

```sh
.venv/bin/python -m scripts.socials.instagram.relationships_worker \
  jessesols anotherhandle --output relationship-capture.json
```

The worker records public profile counts, capture times, observed list usernames
when available, and pair comparisons. Each direction can be true, false, or
unknown. A positive observation can come from the source account's following
list or the target account's follower list. An absence requires a complete
capture in at least one of those lists.

Use `--direction following` to request outgoing follows only. The default
requests both directions. The page and relationship options bound the work.
When Instagram denies anonymous list access, the worker records the affected
direction as unavailable and continues collecting readable public counts.
An incomplete public capture returns exit status 1 and retains its JSON.

December 5, 2026 HTTP probes on a public profile returned counts and HTTP 401
for both relationship list endpoints. The public profile count does not prove
who follows whom.

The worker writes a local export. The existing authenticated mode remains
available with `--provider native` and uses the existing scraper session.
