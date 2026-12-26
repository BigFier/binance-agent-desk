"""Automated release privacy, secret, and trace hygiene auditor.

Run locally (`python scripts/audit_release.py`) and in GitHub Actions CI before every push.
Fails with exit code 1 if any real secret, hardcoded local workstation path, personal
Telegram handle, internal workflow name, or runtime database slips into the repository.
"""

from __future__ import annotations

import os
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

FORBIDDEN_FILES = {
    ".env",
    "desk_state.db",
    "desk_state.db-wal",
    "desk_state.db-shm",
    "audit_log.jsonl",
    "trade_journal.jsonl",
    "pending_plans.json",
    "review_hypotheses.json",
    "binance_lock.pyw",
    ".lock_vault",
}

FORBIDDEN_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("Hardcoded local Windows workspace path", re.compile(r"(?:[dD]:[/\\]MT5|[eE]:[/\\]antigravity|C:[/\\]Users[/\\]Administrator)")),
    ("Personal Telegram handle leak", re.compile(r"\b(?:hdshdgjashds|oobbb1|jackscryptohk)\b", re.IGNORECASE)),
    ("Internal conversation UUID leak", re.compile(r"\b(?:04ebae5b|01a2a8e2|6786e022|2387e208|8ab3f53f)\b", re.IGNORECASE)),
    ("Possible live Binance API key/secret", re.compile(r"BINANCE_API_(?:KEY|SECRET)\s*=\s*[A-Za-z0-9]{24,}")),
    ("Internal team jargon leak", re.compile(r"(?:首席幕僚|四岗编制|老板正式批准)")),
)

SKIP_DIRS = {".git", ".venv", "venv", "__pycache__", ".pytest_cache", "dist", "build", "node_modules"}
SKIP_EXTENSIONS = {".jpg", ".jpeg", ".png", ".gif", ".ico", ".woff", ".woff2", ".pdf", ".pyc"}
SKIP_FILES = {"klinecharts.min.js", "audit_release.py"}


def audit_repository(root: Path = REPO_ROOT) -> list[str]:
    violations: list[str] = []

    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS]
        for fn in filenames:
            p = Path(dirpath) / fn
            rel = p.relative_to(root).as_posix()

            if fn in FORBIDDEN_FILES:
                violations.append(f"[FORBIDDEN_FILE] {rel}")
                continue
            if fn in SKIP_FILES or p.suffix.lower() in SKIP_EXTENSIONS:
                continue

            try:
                content = p.read_text(encoding="utf-8", errors="ignore")
            except Exception as exc:
                violations.append(f"[READ_ERROR] {rel}: {exc}")
                continue

            for label, rx in FORBIDDEN_PATTERNS:
                m = rx.search(content)
                if m:
                    line_no = content.count("\n", 0, m.start()) + 1
                    violations.append(f"[{label}] {rel}:{line_no} -> matched {m.group(0)!r}")

    return violations


def main() -> int:
    violations = audit_repository(REPO_ROOT)
    if violations:
        print(f"AUDIT FAILED ({len(violations)} issues found):", file=sys.stderr)
        for v in violations:
            print(f"  - {v}", file=sys.stderr)
        return 1
    print("AUDIT PASSED: 0 secrets, 0 personal paths, 0 private handles, 0 runtime artifacts.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
