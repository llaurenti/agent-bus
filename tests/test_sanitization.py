"""Fail-closed public-release sanitization and AGPLv3 license invariant tests."""

from __future__ import annotations

import re
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

_EMAIL_RE = re.compile(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}")
_ALLOWED_EMAIL_DOMAINS = ("example.com", "example.org", "users.noreply.github.com", "fsf.org", "gnu.org")

FORBIDDEN_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("local_home_path", re.compile(r"/(?:home|Users)/[a-zA-Z0-9_-]+/")),
    ("phone_number", re.compile(r"\+55\s*\d{2}\s*\d{4,5}-?\d{4}")),
    ("api_key_secret", re.compile(r"\b(?:sk-or-v1-|sk-proj-|sk-ant-|ghp_|github_pat_|AKIA)[A-Za-z0-9_-]{12,}\b")),
    (
        "private_repo_or_client_ref",
        re.compile(r"\b(?:career[-_]workspace|career-copilot|outreach-2c|hubcsr|allara|destaxa|micro1)\b", re.IGNORECASE),
    ),
)

# Synthetic secret strings intentionally used inside sanitizer unit tests
_TEST_ALLOW_SECRET_FILES = frozenset({"tests/test_domain_and_routing.py"})


def _iter_public_files() -> list[Path]:
    files: list[Path] = []
    for path in sorted(REPO_ROOT.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(REPO_ROOT)
        if any(part in {".git", ".venv", "__pycache__", "var", "dist", "build"} for part in rel.parts):
            continue
        if path == Path(__file__).resolve():
            continue
        if path.suffix in {".py", ".md", ".toml", ".json", ".txt", ""}:
            files.append(path)
    return files


class SanitizationInvariantsTests(unittest.TestCase):
    def test_no_pii_secrets_local_paths_or_private_refs_in_public_files(self) -> None:
        violations: list[str] = []
        for path in _iter_public_files():
            rel_str = path.relative_to(REPO_ROOT).as_posix()
            text = path.read_text(encoding="utf-8", errors="ignore")
            for label, pattern in FORBIDDEN_PATTERNS:
                if label == "api_key_secret" and rel_str in _TEST_ALLOW_SECRET_FILES:
                    continue
                match = pattern.search(text)
                if match:
                    violations.append(f"{rel_str}: matched {label} ({match.group(0)!r})")
            for m in _EMAIL_RE.finditer(text):
                email = m.group(0)
                domain = email.rsplit("@", 1)[1].lower()
                if not any(domain == d or domain.endswith(f".{d}") for d in _ALLOWED_EMAIL_DOMAINS):
                    violations.append(f"{rel_str}: disallowed email ({email!r})")
        self.assertEqual(violations, [], "Sanitization check failed:\n" + "\n".join(violations))

    def test_no_dotenv_files_present(self) -> None:
        dotenv_files = [
            p.relative_to(REPO_ROOT)
            for p in REPO_ROOT.rglob(".env*")
            if ".venv" not in p.parts and ".git" not in p.parts
        ]
        self.assertEqual(dotenv_files, [], f"Found forbidden .env files: {dotenv_files}")

    def test_agplv3_license_and_pyproject_metadata(self) -> None:
        lic = (REPO_ROOT / "LICENSE").read_text(encoding="utf-8")
        self.assertIn("GNU AFFERO GENERAL PUBLIC LICENSE", lic)
        self.assertIn("13. Remote Network Interaction", lic)
        pyproject = (REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8")
        self.assertIn("AGPL-3.0-or-later", pyproject)


if __name__ == "__main__":
    unittest.main()
