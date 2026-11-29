import pathlib
import re
import unittest


ROOT = pathlib.Path(__file__).resolve().parents[1]
SOURCE_ROOT = ROOT / "src"

FORBIDDEN_APIS = (
    re.compile(
        r"\b(?:shelve|sqlite3?|pickle|dbm|lmdb|userdefaults|sharedpreferences|"
        r"keychain|asyncstorage|indexeddb|localstorage|sessionstorage)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:document\s*\.\s*cookie|(?:request|response)\s*\.\s*cookies?"
        r"|cookiejar|cookie_jar|(?:get|set|delete)_cookie)\b|"
        r"[\"'](?:cookie|set-cookie)[\"']",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:tempfile|builtins\s*\.\s*open)\b|(?<![.\w])open\s*\(|"
        r"\b(?:os|io)\s*\.\s*(?:open|write|makedirs|mkdir|remove|unlink|"
        r"replace|rename|truncate)\s*\(|"
        r"(?:Path|PurePath)\s*\([^)]*\)\s*\.\s*(?:write_text|write_bytes|open)|"
        r"(?:write_text|write_bytes|read_text|read_bytes)\s*\(",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:user|device|advertising|vendor|session)[_-]?(?:id|identifier)\b"
        r"|\b(?:idfa|idfv|gaid|android_id)\b",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:remote_addr|client_address|getpeername|ip(?:v[46]|_?address)?|"
        r"x-forwarded-for|x-real-ip|cf-connecting-ip|true-client-ip|forwarded-for|"
        r"client\s*\.\s*(?:host|address))\b|"
        r"\b(?:ipinfo\.io|ip-api\.com|ipwho\.is)\b|"
        r"[\"']forwarded[\"']",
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

    def test_guard_detects_planted_forbidden_apis_and_allows_http(self):
        planted_source = """
import shelve
import sqlite3
import SharedPreferences
import keychain
payload = pickle.dumps(user_id)
window.localStorage.setItem("userId", user_id)
document.cookie = "device_id=value"
open("/tmp/device_state", "w")
Path("/tmp/device_state").write_text(device_id)
request.client.host
headers["X-Forwarded-For"]
"""
        self.assertEqual(len(find_forbidden_apis(planted_source)), len(FORBIDDEN_APIS))

        ordinary_source = """
from urllib.request import Request
request = Request("https://example.test/events")
"""
        self.assertEqual(find_forbidden_apis(ordinary_source), [])

    def test_guard_detects_file_and_ip_access_variants(self):
        forbidden_sources = (
            'os.open("/tmp/state", os.O_WRONLY)',
            'io.open("/tmp/state", "w")',
            'storage.write_text("state")',
            'ip = request.remote_addr',
        )
        for source in forbidden_sources:
            with self.subTest(source=source):
                self.assertTrue(find_forbidden_apis(source))
