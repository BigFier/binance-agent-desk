"""Online SQLite snapshots, integrity verification, and isolated restore drills.

Strictly decoupled from trading clients, exchange APIs, and protection threads.
Any backup or maintenance failure is isolated and recorded in health metadata
without blocking or crashing cockpit / guard threads.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import shutil
import sqlite3
import threading
import time
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REQUIRED_CORE_TABLES: tuple[str, ...] = (
    "agent_events",
    "position_guards",
    "oco_groups",
    "trade_ledger",
)
OPTIONAL_TABLES: tuple[str, ...] = (
    "order_tags",
    "shadow_trades",
    "tg_messages",
)
SNAPSHOT_GLOB = "desk-????????T????????????Z-*.db"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify(path: Path) -> str:
    """Verify SQLite integrity and presence of core tables, returning SHA-256 hex."""
    resolved = path.resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f"snapshot not found: {resolved}")
    with closing(sqlite3.connect(resolved.as_uri() + "?mode=ro", uri=True)) as db:
        chk = db.execute("PRAGMA integrity_check").fetchall()
        if chk != [("ok",)]:
            raise ValueError(f"snapshot integrity check failed: {chk}")
        for table in REQUIRED_CORE_TABLES:
            db.execute(f"SELECT 1 FROM {table} LIMIT 1")
    return _file_sha256(resolved)


def verify_with_sidecar(path: Path) -> str:
    """Verify SQLite integrity AND match against `<path>.sha256` sidecar."""
    sidecar = path.with_suffix(".sha256")
    if not sidecar.is_file():
        raise FileNotFoundError(f"checksum sidecar missing: {sidecar}")
    raw = sidecar.read_text(encoding="ascii").strip()
    if not raw:
        raise ValueError(f"checksum sidecar empty: {sidecar}")
    expected = raw.split()[0].lower()
    actual = verify(path).lower()
    if actual != expected:
        raise ValueError(f"checksum mismatch: expected={expected} actual={actual}")
    return actual


def _atomic_write_text(target: Path, content: str, *, encoding: str = "ascii") -> None:
    tmp = target.with_name(f".{target.name}.{uuid.uuid4().hex[:8]}.part")
    try:
        tmp.write_text(content, encoding=encoding)
        tmp.replace(target)
    finally:
        tmp.unlink(missing_ok=True)


def _mirror_snapshot(
    primary_db: Path,
    primary_digest: str,
    mirror_folder: Path,
    *,
    retention_days: int = 14,
) -> Path:
    mirror_folder.mkdir(parents=True, exist_ok=True)
    mirror_db = mirror_folder / primary_db.name
    mirror_tmp = mirror_db.with_suffix(".part")
    mirror_sha = mirror_db.with_suffix(".sha256")
    try:
        shutil.copy2(primary_db, mirror_tmp)
        actual = verify(mirror_tmp)
        if actual.lower() != primary_digest.lower():
            raise ValueError("mirror snapshot digest mismatch")
        _atomic_write_text(mirror_sha, f"{actual}  {mirror_db.name}\n", encoding="ascii")
        mirror_tmp.replace(mirror_db)
    finally:
        mirror_tmp.unlink(missing_ok=True)
        if not mirror_db.exists():
            mirror_sha.unlink(missing_ok=True)
    prune_old_snapshots(mirror_folder, retention_days=retention_days)
    return mirror_db


def prune_old_snapshots(
    folder: Path,
    *,
    retention_days: int = 14,
    now_ts: float | None = None,
) -> int:
    """Delete verified snapshots older than `retention_days`, always keeping newest 1."""
    if not folder.is_dir():
        return 0
    cutoff = (time.time() if now_ts is None else float(now_ts)) - max(1, int(retention_days)) * 86400.0
    candidates = sorted(
        (p for p in folder.glob(SNAPSHOT_GLOB) if p.is_file() and p.with_suffix(".sha256").is_file()),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    removed = 0
    for old in candidates[1:]:
        try:
            if old.stat().st_mtime < cutoff:
                side = old.with_suffix(".sha256")
                old.unlink(missing_ok=True)
                side.unlink(missing_ok=True)
                removed += 1
        except OSError:
            continue
    return removed


def snapshot(
    source: Path,
    folder: Path,
    *,
    timeout_seconds: float = 60.0,
    mirror_folder: Path | None = None,
    retention_days: int = 14,
) -> Path:
    """Create a verified, atomic online SQLite backup snapshot."""
    src_resolved = source.resolve()
    folder.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    target = folder / f"desk-{stamp}-{uuid.uuid4().hex[:12]}.db"
    tmp = target.with_suffix(".part")
    checksum = target.with_suffix(".sha256")
    deadline = time.monotonic() + max(1.0, float(timeout_seconds))

    def _progress(_status: int, _remaining: int, _total: int) -> None:
        if time.monotonic() > deadline:
            raise TimeoutError("online backup timeout")

    try:
        with closing(sqlite3.connect(src_resolved.as_uri() + "?mode=ro", uri=True)) as src, closing(
            sqlite3.connect(tmp)
        ) as dst:
            src.backup(dst, pages=128, progress=_progress, sleep=0.05)
            dst.execute("PRAGMA journal_mode=DELETE")
        digest = verify(tmp)
        _atomic_write_text(checksum, f"{digest}  {target.name}\n", encoding="ascii")
        tmp.replace(target)
    finally:
        tmp.unlink(missing_ok=True)
        if not target.exists():
            checksum.unlink(missing_ok=True)

    if mirror_folder is not None:
        _mirror_snapshot(target, digest, mirror_folder, retention_days=retention_days)
    return target


def restore_drill(snapshot_path: Path, target_dir: Path) -> dict[str, Any]:
    """Run an isolated offline restore drill; never touches production DB."""
    src = snapshot_path.resolve()
    expected_sha = verify_with_sidecar(src)
    target_dir.mkdir(parents=True, exist_ok=True)
    restored = target_dir / f"restored_{src.name}"
    if restored.resolve() == src:
        raise ValueError("restore target must differ from snapshot source")
    shutil.copy2(src, restored)
    verified_sha = verify(restored)
    if verified_sha != expected_sha:
        raise ValueError("restored copy sha256 mismatch")

    table_counts: dict[str, int] = {}
    with closing(sqlite3.connect(restored.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        existing_tables = {
            str(r[0]) for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        for table in (*REQUIRED_CORE_TABLES, *OPTIONAL_TABLES):
            if table in existing_tables:
                table_counts[table] = int(db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])

    return {
        "ok": True,
        "snapshot_name": src.name,
        "sha256": verified_sha,
        "restored_path": str(restored),
        "table_counts": table_counts,
        "drilled_at_utc": _utc_now_iso(),
    }


def _update_health(
    health: dict[str, Any],
    lock: threading.Lock | None,
    **updates: Any,
) -> None:
    if lock is not None:
        with lock:
            health.update(updates)
    else:
        health.update(updates)


def maintain(
    store: Any,
    stop: threading.Event,
    health: dict[str, Any],
    *,
    interval_seconds: float = 3600.0,
    poll_seconds: float = 60.0,
    retention_days: int = 14,
    mirror_folder: Path | None = None,
    health_lock: threading.Lock | None = None,
) -> None:
    """Background maintenance loop with strict per-task fault isolation.

    Backup, off-disk mirror, and 30m market-signal expiry each run in independent
    try/except blocks with isolated schedules, error states, and failure counters so
    a disk-full or backup failure NEVER suppresses event expiry (and vice versa).
    """
    folder = Path(store.db_path).parent / "desk_backups"
    backup_due = 0.0

    if mirror_folder is None:
        env_mirror = (os.getenv("DESK_BACKUP_MIRROR_DIR") or "").strip()
        if env_mirror:
            mirror_folder = Path(env_mirror)

    backup_state: dict[str, Any] = {
        "last_success_utc": None,
        "snapshot": None,
        "sha256": None,
        "error": None,
        "consecutive_failures": 0,
        "runs_ok": 0,
        "runs_failed": 0,
    }
    mirror_state: dict[str, Any] = {
        "dir": str(mirror_folder) if mirror_folder is not None else None,
        "last_success_utc": None,
        "snapshot": None,
        "error": None,
        "consecutive_failures": 0,
        "runs_ok": 0,
        "runs_failed": 0,
    }
    expiry_state: dict[str, Any] = {
        "last_run_utc": None,
        "last_success_utc": None,
        "expired_last_run": 0,
        "expired_total": 0,
        "error": None,
        "consecutive_failures": 0,
        "runs_ok": 0,
        "runs_failed": 0,
    }

    def _sync_health(free_bytes: int | None = None) -> None:
        top_errors = [
            f"{name}: {st['error']}"
            for name, st in (("backup", backup_state), ("expiry", expiry_state))
            if st.get("error")
        ]
        updates: dict[str, Any] = {
            "enabled": True,
            "backup_dir": str(folder),
            "last_success_utc": backup_state["last_success_utc"],
            "snapshot": backup_state["snapshot"],
            "sha256": backup_state["sha256"],
            "error": "; ".join(top_errors) if top_errors else None,
            "mirror_dir": mirror_state["dir"],
            "mirror_last_success_utc": mirror_state["last_success_utc"],
            "mirror_error": mirror_state["error"],
            "last_expire_utc": expiry_state["last_success_utc"],
            "expired_total": expiry_state["expired_total"],
            "consecutive_failures": max(
                int(backup_state["consecutive_failures"]),
                int(expiry_state["consecutive_failures"]),
            ),
            "last_heartbeat_utc": _utc_now_iso(),
            "tasks": {
                "backup": dict(backup_state),
                "mirror": dict(mirror_state),
                "expiry": dict(expiry_state),
            },
        }
        if free_bytes is not None:
            updates["free_bytes"] = free_bytes
        _update_health(health, health_lock, **updates)

    _sync_health()

    while not stop.is_set():
        free_bytes: int | None = None
        new_snap_path: Path | None = None
        new_snap_digest: str | None = None

        # ---- Task 1: Primary Online SQLite Backup (isolated) ----
        if time.monotonic() >= backup_due:
            try:
                new_snap_path = snapshot(Path(store.db_path), folder)
                new_snap_digest = _file_sha256(new_snap_path)
                prune_old_snapshots(folder, retention_days=retention_days)
                backup_state["last_success_utc"] = _utc_now_iso()
                backup_state["snapshot"] = new_snap_path.name
                backup_state["sha256"] = new_snap_digest
                backup_state["error"] = None
                backup_state["consecutive_failures"] = 0
                backup_state["runs_ok"] += 1
                backup_due = time.monotonic() + max(1.0, float(interval_seconds))
            except Exception as exc:
                backup_state["error"] = f"{type(exc).__name__}: {exc}"
                backup_state["consecutive_failures"] += 1
                backup_state["runs_failed"] += 1
                logging.exception("Desk primary backup failed (isolated from mirror & expiry)")

            try:
                if folder.exists():
                    free_bytes = int(shutil.disk_usage(folder).free)
            except OSError:
                free_bytes = None

        # ---- Task 2: Optional Off-Disk Mirror (isolated) ----
        if mirror_folder is not None and new_snap_path is not None and new_snap_digest is not None:
            try:
                _mirror_snapshot(new_snap_path, new_snap_digest, mirror_folder, retention_days=retention_days)
                mirror_state["last_success_utc"] = _utc_now_iso()
                mirror_state["snapshot"] = new_snap_path.name
                mirror_state["error"] = None
                mirror_state["consecutive_failures"] = 0
                mirror_state["runs_ok"] += 1
            except Exception as m_exc:
                mirror_state["error"] = f"{type(m_exc).__name__}: {m_exc}"
                mirror_state["consecutive_failures"] += 1
                mirror_state["runs_failed"] += 1
                logging.exception("Desk backup mirror failed (isolated from backup & expiry)")

        # ---- Task 3: Market-Signal TTL Expiry (ALWAYS runs independently) ----
        expiry_state["last_run_utc"] = _utc_now_iso()
        try:
            exp = int(store.expire_market_events() or 0)
            expiry_state["last_success_utc"] = _utc_now_iso()
            expiry_state["expired_last_run"] = exp
            expiry_state["expired_total"] += exp
            expiry_state["error"] = None
            expiry_state["consecutive_failures"] = 0
            expiry_state["runs_ok"] += 1
        except Exception as e_exc:
            expiry_state["error"] = f"{type(e_exc).__name__}: {e_exc}"
            expiry_state["consecutive_failures"] += 1
            expiry_state["runs_failed"] += 1
            logging.exception("Desk market-event expiry failed (isolated from backup & mirror)")

        _sync_health(free_bytes=free_bytes)
        stop.wait(max(0.05, float(poll_seconds)))


def _cli(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Apex Desk SQLite backup / verify / isolated restore drill")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_snap = sub.add_parser("snapshot", help="Take an online verified SQLite snapshot")
    p_snap.add_argument("source", type=Path)
    p_snap.add_argument("folder", type=Path)
    p_snap.add_argument("--mirror", type=Path, default=None)

    p_ver = sub.add_parser("verify", help="Verify snapshot integrity and sidecar SHA-256")
    p_ver.add_argument("snapshot", type=Path)

    p_drill = sub.add_parser("drill", help="Run isolated offline restore drill")
    p_drill.add_argument("snapshot", type=Path)
    p_drill.add_argument("target_dir", type=Path)

    args = parser.parse_args(argv)
    if args.cmd == "snapshot":
        out = snapshot(args.source, args.folder, mirror_folder=args.mirror)
        print(json.dumps({"ok": True, "snapshot": str(out), "sha256": verify_with_sidecar(out)}, ensure_ascii=False))
        return 0
    if args.cmd == "verify":
        digest = verify_with_sidecar(args.snapshot)
        print(json.dumps({"ok": True, "snapshot": str(args.snapshot), "sha256": digest}, ensure_ascii=False))
        return 0
    if args.cmd == "drill":
        res = restore_drill(args.snapshot, args.target_dir)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(_cli())
