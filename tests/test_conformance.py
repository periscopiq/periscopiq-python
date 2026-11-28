import json
import math
import pathlib
import unittest

from periscopiq import Client

ROOT = pathlib.Path(__file__).resolve().parents[3]
SCENARIO_PATH = ROOT / "packages" / "conformance" / "scenarios.json"
SCHEMA_FIXTURE = ROOT / "packages" / "schemas" / "fixtures"


class FixtureClient(Client):
    def __init__(self, responses, **options):
        self.requests = []
        self.responses = list(responses)
        self.delays = []
        super().__init__(**options)

    def _post(self, body, idempotency_key):
        self.requests.append(
            {
                "method": "POST",
                "url": self._options.endpoint,
                "headers": {
                    "authorization": f"Bearer {self._options.ingest_key}",
                    "content-type": "application/json",
                    "idempotency-key": idempotency_key,
                },
                "body": body,
            }
        )
        response = self.responses.pop(0) if self.responses else {"status": 202}
        if response.get("timeout"):
            raise TimeoutError("fixture timeout")
        return response["status"], response.get("headers", {})

    @staticmethod
    def _retry_delay(attempt):
        return 0

    def _sleep(self, delay):
        self.delays.append(delay)


class SharedConformanceTests(unittest.TestCase):
    def test_shared_scenarios_and_schema_fixtures(self):
        fixtures = json.loads(SCENARIO_PATH.read_text())
        valid_fixture = json.loads((SCHEMA_FIXTURE / "valid/zero-id-minimal.json").read_text())
        invalid_fixture = json.loads(
            (SCHEMA_FIXTURE / "invalid/cohort-field-in-zero-id.json").read_text()
        )
        self.assertEqual(valid_fixture["privacyMode"], "zero_id")
        self.assertTrue(
            any("cohortHash" in item for item in invalid_fixture["events"])
        )

        ids = [scenario["id"] for scenario in fixtures["scenarios"]]
        self.assertEqual(
            ids,
            [
                "batching",
                "retry-429",
                "retry-5xx",
                "retry-timeout",
                "retry-limit",
                "opt-out",
                "privacy-mode",
                "payload-validity",
            ],
        )
        for scenario in fixtures["scenarios"]:
            with self.subTest(scenario=scenario["id"]):
                self.run_scenario(scenario)

    def run_scenario(self, scenario):
        scenario_id = scenario["id"]
        options = {
            "app_id": "app_test000000000000000000000000",
            "ingest_key": "fixture-ingest-key",
            "app_version": "1.2.3",
            "endpoint": "https://ingest.example.test/v1/ingest",
            "batch_size": scenario.get("input", {}).get("batchSize", 25),
        }
        client = FixtureClient(scenario.get("responses", []), **options)
        event_count = scenario.get("input", {}).get("events", 1)
        for index in range(event_count):
            client.event(f"{scenario_id.replace('-', '_')}_{index}")
        if scenario_id == "opt-out":
            client.opt_out()
        client.flush()
        client.shutdown()

        if "expectedAttempts" in scenario:
            self.assertEqual(len(client.requests), scenario["expectedAttempts"])
        if "expectedBatchSizes" in scenario:
            batch_sizes = [
                len(json.loads(request["body"])["events"]) for request in client.requests
            ]
            self.assertEqual(batch_sizes, scenario["expectedBatchSizes"])
        if "expectedRetryAfterMs" in scenario and len(client.requests) > 1:
            self.assertEqual(client.requests[0]["body"], client.requests[1]["body"])
            self.assertEqual(client.delays[0], scenario["expectedRetryAfterMs"] / 1000)
        if scenario_id == "opt-out":
            self.assertEqual(client.requests, [])

        if scenario_id.startswith("retry-") and client.requests:
            self.assertEqual(
                {request["headers"]["idempotency-key"] for request in client.requests},
                {client.requests[0]["headers"]["idempotency-key"]},
            )
            self.assertTrue(all(item["body"] == client.requests[0]["body"] for item in client.requests))

        for request in client.requests:
            self.assertEqual(request["method"], "POST")
            self.assertTrue(request["url"].startswith("https://"))
            self.assertEqual(request["headers"]["content-type"], "application/json")
            self.assertTrue(request["headers"]["authorization"].startswith("Bearer "))
            self.assertRegex(
                request["headers"]["idempotency-key"],
                r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
            )
            self.assertLessEqual(len(request["body"].encode("utf-8")), 64 * 1024)
            payload = json.loads(request["body"])
            self.assertEqual(
                set(payload),
                {"v", "appId", "env", "sdk", "privacyMode", "context", "events"},
            )
            self.assertEqual(payload["v"], 1)
            self.assertEqual(
                payload["privacyMode"],
                scenario.get("expectedPrivacyMode", "zero_id"),
            )
            self.assertRegex(payload["appId"], r"^app_[A-Za-z0-9_-]{8,64}$")
            self.assertIn(payload["env"], ("production", "testflight", "debug"))
            self.assertEqual(set(payload["sdk"]), {"name", "version"})
            self.assertEqual(payload["sdk"]["name"], "periscopiq-python")
            self.assertRegex(payload["sdk"]["version"], r"^\d+\.\d+\.\d+")
            self.assertEqual(
                set(payload["context"]),
                {"platform", "osMajor", "deviceClass", "appVersion", "locale"},
            )
            self.assertEqual(payload["context"]["platform"], "server")
            self.assertIsInstance(payload["context"]["osMajor"], int)
            self.assertIn(
                payload["context"]["deviceClass"],
                ("phone", "tablet", "desktop", "tv", "watch", "headset", "other"),
            )
            self.assertRegex(payload["context"]["appVersion"], r"^\d+\.\d+\.\d+")
            self.assertRegex(payload["context"]["locale"], r"^[a-z]{2,3}(?:-[A-Za-z]{2,4}){0,3}$")
            events = payload["events"]
            self.assertGreaterEqual(len(events), 1)
            self.assertLessEqual(len(events), 100)
            for event in events:
                self.assertIn(event["type"], ("view", "feature", "event", "value"))
                self.assertRegex(event["name"], r"^[a-z][a-z0-9_.]{0,63}$")
                self.assertIsInstance(event["ts"], int)
                self.assertGreaterEqual(event["ts"], 0)
                self.assertLessEqual(event["ts"], 253402300799)
                self.assertEqual(event["ts"] % 60, 0)
                self.assertNotIn("cohortHash", event)
                self.assertNotIn("sessionSeq", event)
                self.assertTrue(set(event).issubset({"type", "name", "ts", "params", "value", "unit"}))
                params = event.get("params", {})
                self.assertIsInstance(params, dict)
                self.assertLessEqual(len(params), 10)
                for key, value in params.items():
                    self.assertRegex(key, r"^[A-Za-z][A-Za-z0-9_.-]{0,31}$")
                    if isinstance(value, str):
                        self.assertLessEqual(len(value), 100)
                    elif isinstance(value, bool):
                        continue
                    else:
                        self.assertIsInstance(value, (int, float))
                        self.assertTrue(math.isfinite(value))
                        if isinstance(value, int):
                            self.assertLess(abs(value), 2**24)
                        elif value.is_integer():
                            self.assertLess(abs(value), 2**24)
                if "value" in event:
                    self.assertIsInstance(event["value"], (int, float))
                    self.assertFalse(isinstance(event["value"], bool))
                    self.assertTrue(math.isfinite(event["value"]))
                if "unit" in event:
                    self.assertRegex(event["unit"], r"^[a-z][a-z0-9_]{0,15}$")


if __name__ == "__main__":
    unittest.main()
