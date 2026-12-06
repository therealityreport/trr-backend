# Instagram relationship capture

Run the on-demand worker from `TRR-Backend` with the existing Instagram scraper session.

```sh
.venv/bin/python -m scripts.socials.instagram.relationships_worker \
  jessesols anotherhandle --output relationship-capture.json
```

The output contains observed usernames, reported totals, capture times, and a comparison for every pair of input accounts. Each direction can be true, false, or unknown. A positive observation can come from the source account's following list or the target account's follower list. An absence requires a complete capture in at least one of those lists.

Use `--direction following` to capture outgoing follows for every input account first. This is useful when the accounts have far more followers than accounts they follow. The default captures both directions. Use the page and relationship limits to control the work. The worker stops further requests on a rate limit or access failure from the relationship endpoint. The output reports incomplete and skipped directions. Keep the export private.

This worker writes a local export. The dashboard and queued following snapshots continue to use the existing database contract.

## Apify batch capture

The same worker can call the [Instagram relationship Actor](https://apify.com/scraping_solutions/instagram-scraper-followers-following-no-cookies) directly over HTTP. Configure `TRR_APIFY_API_TOKEN`, `APIFY_API_TOKEN`, or `APIFY_TOKEN` as an environment secret. This provider uses Apify authentication and does not open a browser or load an Instagram session.

```sh
.venv/bin/python -m scripts.socials.instagram.relationships_worker \
  jessesols hatsbyabbey --provider apify --direction following \
  --max-relationships 100 --max-charge-usd 0.20 \
  --output relationship-capture.json
```

The Actor limit applies to each account. The worker groups accounts by direction on paid plans and submits one run per account and direction on the Free plan. The actor's Free API processes only the first account in each run. When the actor reports its daily quota, the worker stops submitting runs and reports which lists it skipped. The worker divides the total charge cap across the planned runs. Each run ID is printed after launch and included in the export. If the run continues after the local process ends, use that run's usernames and direction with `--apify-run-id RUN_ID` to read its dataset without starting a new run.

Apify may return a partial list even when a run succeeds. With `--expected-counts`, provide a JSON object of independently verified profile counts, such as `{"jessesols":{"following":2651}}`. The worker can mark a list complete when its unique rows match a supplied count and the actor does not report more pages. Partial lists still verify the follows they contain. Without count evidence, absent handles stay unknown.
