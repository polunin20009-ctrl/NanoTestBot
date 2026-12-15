from __future__ import annotations

import json
from pathlib import Path

from market_benchmark import AppendOnlyMarketJournal
from storage_sidecar_cleanup import (
    cleanup_storage_sidecars,
    format_storage_cleanup_log_line,
)


def _record(key: str, *, captured: str, payload: str = "p") -> dict:
    return {
        "schema_version": 1,
        "record_type": "market_odds_snapshot",
        "record_key": key,
        "fixture_id": 1,
        "captured_at_utc": captured,
        "shadow_only": True,
        "production_applied": False,
        "payload": payload,
    }


def test_cleanup_skips_under_threshold(tmp_path: Path) -> None:
    path = tmp_path / "market.jsonl"
    journal = AppendOnlyMarketJournal(path)
    assert journal.append(_record("a", captured="2026-12-15T12:00:00Z"))
    report = cleanup_storage_sidecars(
        market_journal_path=str(path),
        compact_bytes=10 * 1024 ** 3,
    )
    assert report.skipped == 1
    assert report.compacted == 0
    assert path.exists()
    assert Path(journal.index_path).exists()


def test_cleanup_compacts_oversized_index_without_touching_jsonl(
    tmp_path: Path,
) -> None:
    path = tmp_path / "market.jsonl"
    # Build a fat index (full payloads), then compact with tiny lookback.
    fat = AppendOnlyMarketJournal(path, payload_lookback_days=3650.0)
    rows = [
        _record(f"k{i}", captured="2026-09-01T12:00:00Z", payload="x" * 800)
        for i in range(40)
    ]
    assert all(fat.append_many(rows))
    before = Path(fat.index_path).stat().st_size
    report = cleanup_storage_sidecars(
        market_journal_path=str(path),
        compact_bytes=1,
        payload_lookback_days=1.0,
        force=True,
    )
    assert report.errors == 0
    assert report.compacted == 1
    assert path.read_text(encoding="utf-8").count("\n") == 40
    after = Path(fat.index_path).stat().st_size
    assert after <= before
    # Keys remain; payloads for September are dropped under 1-day lookback.
    compact = AppendOnlyMarketJournal(path, payload_lookback_days=1.0)
    stats = compact.memory_stats()
    assert stats["indexed_records"] == 40
    assert stats["payload_records"] == 0
    assert "STORAGE_SIDECAR_CLEANUP" in format_storage_cleanup_log_line(report)
    # Archives/jsonl untouched as source of truth.
    assert json.loads(path.read_text(encoding="utf-8").splitlines()[0])[
        "record_key"
    ] == "k0"
