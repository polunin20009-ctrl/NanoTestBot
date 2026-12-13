from __future__ import annotations

import os
import time
from pathlib import Path

from tmp_junk_cleanup import (
    cleanup_goalbot_tmp_junk,
    discover_tmp_junk_paths,
    format_cleanup_log_line,
)


def test_discover_only_known_prefixes(tmp_path: Path) -> None:
    keep = tmp_path / "unrelated-cache"
    keep.mkdir()
    (tmp_path / "goalbot-shadow-ml-spool-abc").mkdir()
    (tmp_path / "wide-discovery-xyz.sqlite3").write_text("x", encoding="utf-8")
    (tmp_path / "systemd-private-abc").mkdir()

    found = {p.name for p in discover_tmp_junk_paths(tmp_root=str(tmp_path))}
    assert "goalbot-shadow-ml-spool-abc" in found
    assert "wide-discovery-xyz.sqlite3" in found
    assert "unrelated-cache" not in found
    assert "systemd-private-abc" not in found


def test_cleanup_skips_young_and_in_use(tmp_path: Path) -> None:
    old_dir = tmp_path / "goalbot-shadow-ml-old"
    young_dir = tmp_path / "goalbot-shadow-ml-young"
    used_file = tmp_path / "wide-discovery-used.sqlite3"
    old_dir.mkdir()
    young_dir.mkdir()
    used_file.write_text("busy", encoding="utf-8")
    (old_dir / "blob").write_text("1234567890", encoding="utf-8")

    old_age = time.time() - 7200
    os.utime(old_dir, (old_age, old_age))
    os.utime(used_file, (old_age, old_age))

    report = cleanup_goalbot_tmp_junk(
        tmp_root=str(tmp_path),
        min_age_seconds=3600,
        referenced_paths=[str(used_file)],
        dry_run=False,
    )

    assert not old_dir.exists()
    assert young_dir.exists()
    assert used_file.exists()
    assert report.deleted == 1
    assert report.skipped_young >= 1
    assert report.skipped_in_use == 1
    assert report.bytes_deleted >= 10
    assert "deleted=1" in format_cleanup_log_line(report)


def test_cleanup_dry_run_does_not_delete(tmp_path: Path) -> None:
    target = tmp_path / "goalbot-wide-research-abc"
    target.mkdir()
    (target / "observations").mkdir()
    old_age = time.time() - 10_000
    os.utime(target, (old_age, old_age))

    report = cleanup_goalbot_tmp_junk(
        tmp_root=str(tmp_path),
        min_age_seconds=60,
        referenced_paths=[],
        dry_run=True,
    )
    assert target.exists()
    assert report.deleted == 1
    assert report.deleted_paths
