import json
import io
import os
import threading
import time
import urllib.error
import unittest
from unittest.mock import patch

from periscopiq import Client, EventOptions
from periscopiq.client import _NoRedirect


class ScriptedClient(Client):
    def __init__(self, responses=None, **options):
        self.requests = []
        self.responses = list(responses or [])
        self.delays = []
        super().__init__(**options)

    def _post(self, body, idempotency_key):
        self.requests.append((body, idempotency_key))
        return self.responses.pop(0) if self.responses else (202, {})

    @staticmethod
    def _retry_delay(attempt):
        return 0

    def _sleep(self, delay):
        self.delays.append(delay)


OPTIONS = {
    "app_id": "app_test000000000000000000000000",
    "ingest_key": "pq_ing_production_123456789012345678901234",
    "app_version": "1.2.3",
    "endpoint": "https://ingest.example.test/v1/ingest",
}


class ClientTests(unittest.TestCase):
    def test_locale_defaults_to_und_and_normalizes_language_script_and_region(self):
        default_client = ScriptedClient(**OPTIONS)
        default_client.event("default_locale")
        default_client.shutdown()
        default_payload = json.loads(default_client.requests[0][0])

        localized_client = ScriptedClient(locale="ZH_hant_tw", **OPTIONS)
        localized_client.event("supplied_locale")
        localized_client.shutdown()
        localized_payload = json.loads(localized_client.requests[0][0])

        self.assertEqual(default_payload["context"]["locale"], "und")
        self.assertEqual(localized_payload["context"]["locale"], "zh-Hant-TW")

    def test_locale_rejects_non_region_subtags(self):
        with self.assertRaisesRegex(ValueError, "invalid locale"):
            Client(locale="en-US-u-ca-gregory", **OPTIONS)

    def test_endpoint_requires_a_valid_https_authority_without_credentials_or_fragment(self):
        invalid_endpoints = (
            "http://ingest.example.test/v1",
            "https://",
            "https:///v1",
            "https://ingest.example.test:bad/v1",
            "https://ingest.example.test:/v1",
            "https://user@ingest.example.test/v1",
            "https://ingest.example.test/v1#fragment",
            "https://ingest.example.test/v1\n",
        )
        for endpoint in invalid_endpoints:
            with self.subTest(endpoint=endpoint), self.assertRaisesRegex(
                ValueError, "invalid endpoint"
            ):
                Client(**{**OPTIONS, "endpoint": endpoint})

    def test_ingest_key_rejects_non_header_characters(self):
        for ingest_key in ("bad key", "key\r\nInjected: true", "café"):
            with self.subTest(ingest_key=ingest_key), self.assertRaisesRegex(
                ValueError, "invalid ingest_key"
            ):
                Client(**{**OPTIONS, "ingest_key": ingest_key})

    def test_shutdown_sends_valid_server_zero_id_envelope(self):
        client = ScriptedClient(**OPTIONS)
        client.event("job_completed", EventOptions(params={"queue": "email"}))
        client.shutdown()

        self.assertEqual(len(client.requests), 1)
        payload = json.loads(client.requests[0][0])
        self.assertEqual(payload["privacyMode"], "zero_id")
        self.assertEqual(payload["context"]["platform"], "server")
        self.assertEqual(payload["events"][0]["name"], "job_completed")
        self.assertNotIn("cohortHash", payload["events"][0])

    def test_opt_out_discards_queued_events(self):
        client = ScriptedClient(**OPTIONS)
        client.event("before_opt_out")
        client.opt_out()
        client.flush()
        client.event("after_opt_out")
        client.shutdown()
        self.assertEqual(client.requests, [])

    def test_retries_reuse_body_and_idempotency_key(self):
        client = ScriptedClient(
            responses=[(503, {}), (202, {})],
            **OPTIONS,
        )
        client.event("retry_me")
        client.flush()
        client.shutdown()
        self.assertEqual(len(client.requests), 2)
        self.assertEqual(client.requests[0], client.requests[1])

    def test_invalid_names_and_values_are_dropped(self):
        client = ScriptedClient(**OPTIONS)
        client.event("User.email")
        client.value("large_integer", 2**24)
        client.event("safe_event")
        client.shutdown()
        payload = json.loads(client.requests[0][0])
        self.assertEqual([event["name"] for event in payload["events"]], ["safe_event"])

    def test_unauthorized_key_stops_the_client_without_retrying(self):
        client = ScriptedClient(responses=[(401, {}), (202, {})], **OPTIONS)
        client.event("unauthorized")
        client.flush()
        client.event("after_unauthorized")
        client.flush()
        client.shutdown()
        self.assertEqual(len(client.requests), 1)

    def test_params_are_snapshotted_when_event_is_enqueued(self):
        params = {"queue": "before"}
        client = ScriptedClient(**OPTIONS)
        client.event("snapshot", EventOptions(params=params))
        params["queue"] = "after"
        client.shutdown()

        payload = json.loads(client.requests[0][0])
        self.assertEqual(payload["events"][0]["params"], {"queue": "before"})

    def test_param_string_limit_uses_utf16_code_units(self):
        client = ScriptedClient(**OPTIONS)
        client.event("valid_utf16", EventOptions(params={"value": "😀" * 50}))
        client.event("too_long_utf16", EventOptions(params={"value": "😀" * 51}))
        client.event("invalid_unicode", EventOptions(params={"value": "\ud800"}))
        client.shutdown()

        payload = json.loads(client.requests[0][0])
        self.assertEqual([event["name"] for event in payload["events"]], ["valid_utf16"])

    def test_debug_diagnostics_do_not_raise_if_stdout_is_unavailable(self):
        client = Client(**OPTIONS, debug=True)
        with patch("builtins.print", side_effect=OSError("stdout closed")):
            client.event("Invalid.Name")
        client.shutdown(timeout=1)

    def test_retry_after_is_capped_at_one_minute(self):
        self.assertEqual(Client._retry_after({"Retry-After": "86400"}), 60)

    def test_redirects_are_not_followed_and_http_errors_are_closed(self):
        client = Client(**OPTIONS, debug=True)
        request = urllib.request.Request(OPTIONS["endpoint"], method="POST")
        self.assertIsNone(
            _NoRedirect().redirect_request(request, object(), 302, "Found", {}, "http://other.test/")
        )
        response = io.BytesIO(b"redirect")
        error = urllib.error.HTTPError(OPTIONS["endpoint"], 302, "Found", {}, response)
        with patch("periscopiq.client._HTTP_OPENER.open", side_effect=error) as open_request:
            self.assertEqual(client._post("{}", "idempotency"), (302, error.headers))
        self.assertEqual(open_request.call_count, 1)
        self.assertEqual(
            open_request.call_args.args[0].get_header("Authorization"),
            f"Bearer {OPTIONS['ingest_key']}",
        )
        self.assertTrue(response.closed)
        client.shutdown(timeout=1)

    def test_sender_survives_unexpected_transport_errors(self):
        class RaisingClient(ScriptedClient):
            def _post(self, body, idempotency_key):
                self.requests.append((body, idempotency_key))
                if len(self.requests) == 1:
                    raise ValueError("malformed response")
                return 202, {}

        client = RaisingClient(batch_size=1, **OPTIONS)
        client.event("first")
        client.flush(timeout=1)
        client.event("second")
        client.flush(timeout=1)
        client.shutdown(timeout=1)
        self.assertEqual(len(client.requests), 2)

    def test_flush_and_shutdown_observe_deadlines(self):
        started = threading.Event()
        release = threading.Event()

        class BlockingClient(ScriptedClient):
            def _post(self, body, idempotency_key):
                started.set()
                release.wait()
                return 202, {}

        client = BlockingClient(batch_size=1, **OPTIONS)
        client.event("deadline")
        self.assertTrue(started.wait(1))
        start = time.monotonic()
        client.flush(timeout=0.01)
        self.assertLess(time.monotonic() - start, 0.5)
        start = time.monotonic()
        client.shutdown(timeout=0.01)
        self.assertLess(time.monotonic() - start, 0.5)
        release.set()
        client._worker.join(timeout=1)
        self.assertFalse(client._worker.is_alive())

    @unittest.skipUnless(hasattr(os, "fork"), "fork is unavailable")
    def test_sender_restarts_in_a_forked_child(self):
        client = ScriptedClient(**OPTIONS)
        parent_worker = client._worker.ident
        pid = os.fork()
        if pid == 0:
            try:
                child_ok = client._worker.is_alive() and client._worker.ident != parent_worker
                client.event("child_event")
                client.shutdown(timeout=1)
                os._exit(0 if child_ok else 1)
            except BaseException:
                os._exit(1)
        _, status = os.waitpid(pid, 0)
        client.shutdown(timeout=1)
        self.assertEqual(os.waitstatus_to_exitcode(status), 0)


if __name__ == "__main__":
    unittest.main()
