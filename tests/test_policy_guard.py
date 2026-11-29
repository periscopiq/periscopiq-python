import pathlib
import re
import unittest


ROOT = pathlib.Path(__file__).resolve().parents[1]
SOURCE_ROOT = ROOT / "src"

FORBIDDEN_APIS = (
    re.compile(r"\b(?:shelve|sqlite3|pickle|dbm|lmdb)\b", re.IGNORECASE),
    re.compile(r"\b(?:localstorage|sessionstorage|local_storage|session_storage)\b", re.IGNORECASE),
    re.compile(
        r"\b(?:document\s*\.\s*cookie|(?:request|response)\s*\.\s*cookies?"
        r"|cookiejar|cookie_jar|(?:get|set|delete)_cookie)\b"
        r"|[\"'](?:cookie|set-cookie)[\"']",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:user|device|advertising|vendor|session)[_-]?(?:id|identifier)\b"
        r"|\b(?:idfa|idfv|gaid|android_id)\b",
        re.IGNORECASE,
    ),
)


def find_forbidden_apis(source: str) -> list[str]:
    return [pattern.pattern for pattern in FORBIDDEN_APIS if pattern.search(source)]


class ProductionPolicyGuardTests(unittest.TestCase):
    def test_production_sources_do_not_use_forbidden_apis(self):
        violations = [
            f"{path.relative_to(ROOT)}: {rule}"
            for path in sorted(SOURCE_ROOT.rglob("*.py"))
            for rule in find_forbidden_apis(path.read_text(encoding="utf-8"))
        ]
        self.assertEqual(violations, [])

    def test_guard_detects_planted_forbidden_apis_but_allows_tempfile_and_http(self):
        planted_source = """
import shelve
import sqlite3
payload = pickle.dumps(user_id)
window.localStorage.setItem("userId", user_id)
document.cookie = "device_id=value"
"""
        self.assertEqual(len(find_forbidden_apis(planted_source)), len(FORBIDDEN_APIS))

        ordinary_source = """
import tempfile
from urllib.request import Request
request = Request("https://example.test/events")
"""
        self.assertEqual(find_forbidden_apis(ordinary_source), [])
