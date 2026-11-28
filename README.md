# PeriscopIQ Python SDK

Zero-ID server-side event capture for Python 3.10+. The package has no runtime dependencies; it
uses only Python's standard library. Events stay in a bounded in-memory buffer and are sent in
background batches.

## Install

```sh
pip install periscopiq
```

The PyPI release workflow is disabled until the repository variable
`PYPI_SDK_PUBLISH_ENABLED` is set and PyPI trusted publishing is configured.

## Quickstart

Keep the server ingest key in server-side secret management. Replace placeholders with values
created for your app; never put the key in browser/mobile code or logs.

```python
from periscopiq import create_client

analytics = create_client(
    app_id="app_YOUR_APP_ID",
    ingest_key="YOUR_SERVER_INGEST_KEY",
    app_version="1.0.0",
)

analytics.event("job_completed", options=None)
analytics.value("job_duration", 2.5)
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
are not followed, `Retry-After` is capped at 60 seconds, and event params are snapshotted when
enqueued. A client created before a process fork restarts its sender in the child and discards the
inherited event queue.

## Tests

From the repository root, run `python3 -m unittest discover -s sdks/python/tests`. The conformance
tests load `packages/conformance/scenarios.json` and use an in-memory scripted transport.
