"""Safe compaction of derived journal sidecars.

Never deletes JSONL journals, gzip archives, research SQLite DBs, or champion
state.  Only rebuilds oversized / outdated ``*.index.sqlite3`` market
sidecars so historical ``payload_json`` is dropped while every ``record_key``
stays for append-once dedupe.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from market_benchmark.storage import (
    DEFAULT_PAYLOAD_LOOKBACK_DAYS,
    AppendOnlyMarketJournal,
)

logger = logging.getLogger(__name__)

DEFAULT_MARKET_INDEX_COMPACT_BYTES = 4 * 1024 ** 3


@dataclass
class StorageSidecarCleanupReport:
    scanned: int = 0
    compacted: int = 0
    skipped: int = 0
    errors: int = 0
    bytes_reclaimed: int = 0
    actions: List[Dict[str, Any]] = field(default_factory=list)
    error_messages: List[str] = field(default_factory=list)

    def as_dict(self) -> Dict[str, Any]:
        return {
            "scanned": self.scanned,
            "compacted": self.compacted,
            "skipped": self.skipped,
            "errors": self.errors,
            "bytes_reclaimed": self.bytes_reclaimed,
            "actions": list(self.actions),
            "error_messages": list(self.error_messages),
        }


def cleanup_storage_sidecars(
    *,
    market_journal_path: str,
    market_index_path: Optional[str] = None,
    compact_bytes: int = DEFAULT_MARKET_INDEX_COMPACT_BYTES,
    payload_lookback_days: float = DEFAULT_PAYLOAD_LOOKBACK_DAYS,
    force: bool = False,
    dry_run: bool = False,
) -> StorageSidecarCleanupReport:
    """Compact derived market index when it exceeds ``compact_bytes``.

    Archives and the active JSONL are never removed.  If the index is below the
    size threshold and already on the compact schema, the call is a no-op.
    """

    report = StorageSidecarCleanupReport()
    journal_path = os.path.abspath(os.path.expanduser(market_journal_path))
    index_path = os.path.abspath(
        os.path.expanduser(
            market_index_path or (journal_path + ".index.sqlite3")
        )
    )
    report.scanned = 1

    size = 0
    try:
        if os.path.isfile(index_path):
            size = int(os.path.getsize(index_path))
    except OSError as exc:
        report.errors += 1
        report.error_messages.append(f"stat:{index_path}:{exc}")
        return report

    over_budget = size >= max(0, int(compact_bytes))
    if not force and not over_budget and size > 0:
        # Still allow schema/lookback migration via journal.compact_index when
        # force is false but file exists under budget: only size gates auto runs.
        report.skipped += 1
        report.actions.append(
            {
                "target": "market_benchmark_index",
                "action": "skipped",
                "reason": "under_threshold",
                "size_bytes": size,
                "threshold_bytes": int(compact_bytes),
            }
        )
        return report

    if size <= 0 and not force:
        report.skipped += 1
        report.actions.append(
            {
                "target": "market_benchmark_index",
                "action": "skipped",
                "reason": "missing_index",
                "size_bytes": 0,
            }
        )
        return report

    if dry_run:
        report.compacted += 1
        report.actions.append(
            {
                "target": "market_benchmark_index",
                "action": "would_rebuild",
                "size_bytes": size,
                "threshold_bytes": int(compact_bytes),
                "payload_lookback_days": float(payload_lookback_days),
            }
        )
        return report

    journal = AppendOnlyMarketJournal(
        journal_path,
        index_path=index_path,
        payload_lookback_days=payload_lookback_days,
    )
    try:
        result = journal.compact_index(force=True)
    except Exception as exc:  # noqa: BLE001 - maint path must never raise
        report.errors += 1
        report.error_messages.append(f"compact:{index_path}:{exc}")
        logger.exception(
            "[STORAGE_SIDECAR_CLEANUP] market index compact failed path=%s",
            index_path,
        )
        return report

    reclaimed = int(result.get("bytes_reclaimed") or 0)
    report.compacted += 1
    report.bytes_reclaimed += max(0, reclaimed)
    report.actions.append(
        {
            "target": "market_benchmark_index",
            **result,
            "threshold_bytes": int(compact_bytes),
        }
    )
    return report


def format_storage_cleanup_log_line(report: object) -> str:
    data = (
        report.as_dict()
        if isinstance(report, StorageSidecarCleanupReport)
        else dict(report)
    )
    mb = float(data.get("bytes_reclaimed") or 0) / (1024.0 * 1024.0)
    return (
        "[STORAGE_SIDECAR_CLEANUP] "
        f"scanned={data.get('scanned', 0)} compacted={data.get('compacted', 0)} "
        f"skipped={data.get('skipped', 0)} errors={data.get('errors', 0)} "
        f"reclaimed_mb={mb:.1f}"
    )
