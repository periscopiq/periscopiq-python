# PeriscopIQ Python SDK

Python server SDK for [PeriscopIQ](https://docs.periscopiq.com), privacy-first app analytics.
This SDK sends events in Zero-ID mode only (no end-user identifiers); the optional Anonymous
Cohort mode is not implemented in this package. Documentation: https://docs.periscopiq.com

Zero-ID server-side event capture for Python 3.10+. The package has no runtime dependencies; it
uses only Python's standard library. Events stay in a bounded in-memory buffer and are sent in
background batches.

This server SDK stores nothing on an end-user device and sends no end-user identifier by default.

## Privacy-label draft (pending legal review)

These are draft disclosures, not legal advice or approved store submissions. They describe this
SDK's Zero-ID payload only; app publishers must assess all data practices in their own app.

- Apple App Privacy: Product Interaction and Diagnostics; Not Linked to You; Not used for tracking.
- Google Play Data safety: App interactions and diagnostics; not shared; no identifiers.

The SDK does not read, send, or derive information from IP addresses. Its optional `locale`
setting is normalized as language, optional script, and optional two-letter region (for example,
`zh-Hant-TW`). It defaults to `und`; when no region is supplied, the ingestion service can use
Cloudflare `cf.country`.

## Install

Install from PyPI:

```sh
pip install periscopiq
```

Or install from source:

```sh
pip install git+https://github.com/periscopiq/periscopiq-python.git
```

or from a local checkout: `pip install .`

## Quickstart

Keep the server ingest key in server-side secret management. Replace placeholders with values
created for your app; never put the key in browser/mobile code or logs.

The code snippets in this README are drafts pending legal review.

```python
from periscopiq import EventOptions, create_client

analytics = create_client(
    app_id="app_YOUR_APP_ID",
    ingest_key="YOUR_SERVER_INGEST_KEY",
    app_version="1.0.0",
)

analytics.event("job_completed")
analytics.value("job_duration", 2.5)
analytics.transition("onboarding", "signup", "welcome", EventOptions(step_index=2))
analytics.flush()
analytics.shutdown()
```

Use static names and bounded aggregate values only. Never copy request data, IP addresses,
identifiers, tokens, raw URLs, or free-text errors into analytics. The SDK is Zero-ID only and
does not inspect requests or derive end-user identifiers.

## Example: background job

```python
from periscopiq import EventOptions, create_client

analytics = create_client(
    app_id="app_YOUR_APP_ID",
    ingest_key="YOUR_SERVER_INGEST_KEY",
    app_version="1.0.0",
    batch_size=25,
)

def process_batch():
    # Emit only a reviewed, aggregate outcome.
    analytics.event("batch_completed", EventOptions(params={"queue": "email"}))

try:
    process_batch()
finally:
    analytics.shutdown()
```

`shutdown()` flushes buffered events and waits for background delivery. `flush()` can be called
when the application needs to await delivery before a request or task ends. `opt_out()` discards
buffered events; the application owns persisting its opt-out choice. `debug=True` suppresses
network requests. Both wait methods accept an optional `timeout` in seconds; queued events are
dropped if the deadline expires. The interpreter-exit hook uses a 10-second deadline. Redirects
are not followed, `Retry-After` is honored up to 24 hours (parking the batch without blocking
`flush()` past 30 seconds, capping each batch at five total attempts, and still blocking later
queued batches through a final-attempt `Retry-After` window), and event params are snapshotted when
enqueued. A client created before a process fork restarts its sender in the child and discards the
inherited event queue.

## Tests

Run `PYTHONPATH=src python3 -m unittest discover -s tests` from the repository root. The conformance tests load
the vendored `conformance/scenarios.json` and `conformance/fixtures/` and use an in-memory
scripted transport.

## License

MIT. Copyright (c) 2026 PeriscopIQ. See [LICENSE](LICENSE).
