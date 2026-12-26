from __future__ import annotations

import logging
import time
from typing import Any, Callable

from .analytics import compute_snapshot_delta
from .models import AccountSnapshot
from .snapshot import SnapshotService


def run_watch_once(service: SnapshotService) -> tuple[AccountSnapshot, dict[str, Any]]:
    """Collect one snapshot and compute diff against the previous saved snapshot."""
    prev = service.load_latest_snapshot()
    curr = service.collect_account_snapshot(include_market=True, save=True)
    delta = compute_snapshot_delta(prev, curr)
    return curr, delta


def run_watch_loop(
    service: SnapshotService,
    interval_seconds: int,
    max_cycles: int | None = None,
    on_cycle: Callable[[AccountSnapshot, dict[str, Any]], None] | None = None,
) -> None:
    """Continuously run periodic observation snapshots with resilient error logging."""
    service.data_dir.mkdir(parents=True, exist_ok=True)
    log_path = service.data_dir / "watcher.log"

    logger = logging.getLogger("binance_assistant.watcher")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        handler = logging.FileHandler(log_path, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
        logger.addHandler(handler)

    cycle = 0
    while max_cycles is None or cycle < max_cycles:
        cycle += 1
        try:
            curr, delta = run_watch_once(service)
            logger.info(
                "cycle=%d equity=%.2f alerts=%d errors=%d eq_delta=%.2f",
                cycle,
                curr.total_equity_usdt,
                len(curr.alerts),
                len(curr.errors),
                delta.get("equity_delta_usdt", 0.0),
            )
            if on_cycle is not None:
                on_cycle(curr, delta)
        except KeyboardInterrupt:
            logger.info("watcher stopped by KeyboardInterrupt")
            raise
        except Exception as exc:
            logger.exception("watcher cycle=%d failed: %s", cycle, exc)

        if max_cycles is not None and cycle >= max_cycles:
            break
        try:
            time.sleep(max(1, interval_seconds))
        except KeyboardInterrupt:
            logger.info("watcher sleep interrupted by KeyboardInterrupt")
            break
