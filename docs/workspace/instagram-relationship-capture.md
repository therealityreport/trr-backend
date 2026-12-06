# Instagram relationship capture

Run the on-demand worker from `TRR-Backend` with the existing Instagram scraper session.

```sh
.venv/bin/python -m scripts.socials.instagram.relationships_worker \
  jessesols anotherhandle --output relationship-capture.json
```

The output contains observed usernames, reported totals, capture times, and a comparison for every pair of input accounts. Each direction can be true, false, or unknown. A positive observation can come from the source account's following list or the target account's follower list. An absence requires a complete capture in at least one of those lists.

Use `--direction following` to capture outgoing follows for every input account first. This is useful when the accounts have far more followers than accounts they follow. The default captures both directions. Use the page and relationship limits to control the work. The worker stops further requests on a rate limit or access failure from the relationship endpoint. The output reports incomplete and skipped directions. Keep the export private.

This worker writes a local export. The dashboard and queued following snapshots continue to use the existing database contract.
