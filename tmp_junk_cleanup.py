"""Safe cleanup of orphaned Goalbot temp junk under /tmp.

Shadow ML / wide-discovery workers create large TemporaryDirectory and mkstemp
artifacts. When a worker is killed (OOM, timeout, crash) those paths are often
left behind and can fill the root disk. This module removes only known junk
prefixes that are old enough and not referenced by a live process.
"""

from __future__ import annotations

import logging
import os
import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Set

logger = logging.getLogger(__name__)

DEFAULT_TMP_ROOT = "/tmp"
DEFAULT_MIN_AGE_SECONDS = 30 * 60
DEFAULT_PATTERNS: Sequence[str] = (
    "goalbot-shadow-ml-*",
    "goalbot-shadow-ml-spool-*",
    "goalbot-wide-research-*",
    "goalbot-reputation-*",
    "wide-discovery-*.sqlite3",
    "wide-discovery-*",
)


@dataclass
class TmpJunkCleanupReport:
    root: str
    min_age_seconds: float
    scanned: int = 0
    deleted: int = 0
    skipped_young: int = 0
    skipped_in_use: int = 0
    skipped_errors: int = 0
    bytes_deleted: int = 0
    deleted_paths: List[str] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)

    def as_dict(self) -> Dict[str, object]:
        return {
            "root": self.root,
            "min_age_seconds": self.min_age_seconds,
            "scanned": self.scanned,
            "deleted": self.deleted,
            "skipped_young": self.skipped_young,
            "skipped_in_use": self.skipped_in_use,
            "skipped_errors": self.skipped_errors,
            "bytes_deleted": self.bytes_deleted,
            "deleted_paths": list(self.deleted_paths),
            "errors": list(self.errors),
        }


def _path_size_bytes(path: Path) -> int:
    if path.is_symlink():
        return 0
    if path.is_file():
        try:
            return int(path.stat().st_size)
        except OSError:
            return 0
    total = 0
    if not path.is_dir():
        return 0
    for root, _dirs, files in os.walk(path, followlinks=False):
        for name in files:
            try:
                total += int((Path(root) / name).stat().st_size)
            except OSError:
                continue
    return total


def _iter_proc_text(path: str) -> str:
    try:
        with open(path, "rb") as handle:
            return handle.read().decode("utf-8", errors="ignore")
    except OSError:
        return ""


def collect_referenced_tmp_paths(tmp_root: str = DEFAULT_TMP_ROOT) -> Set[str]:
    """Paths under tmp_root that appear open or referenced by a live process."""

    root = os.path.abspath(tmp_root)
    root_prefix = root.rstrip("/") + "/"
    referenced: Set[str] = set()

    def _maybe_add(raw: str) -> None:
        text = str(raw or "").strip()
        if not text:
            return
        # cmdline may contain trailing noise; take absolute /tmp paths only.
        if not text.startswith(root_prefix) and text != root:
            # Sometimes paths are split; also accept exact file under root.
            if text.startswith("/tmp/") and root == "/tmp":
                pass
            else:
                return
        candidate = text.split("\x00", 1)[0].split(" ", 1)[0]
        if not (candidate.startswith(root_prefix) or candidate == root):
            if candidate.startswith("/tmp/") and root == "/tmp":
                pass
            else:
                return
        referenced.add(os.path.abspath(candidate))

    try:
        proc_entries = os.listdir("/proc")
    except OSError:
        return referenced

    for entry in proc_entries:
        if not entry.isdigit():
            continue
        pid_dir = f"/proc/{entry}"
        fd_dir = f"{pid_dir}/fd"
        try:
            fd_names = os.listdir(fd_dir)
        except OSError:
            fd_names = []
        for fd_name in fd_names:
            try:
                target = os.readlink(f"{fd_dir}/{fd_name}")
            except OSError:
                continue
            if target.startswith(root_prefix) or target == root:
                referenced.add(os.path.abspath(target))

        for source in (
            f"{pid_dir}/cmdline",
            f"{pid_dir}/environ",
        ):
            blob = _iter_proc_text(source)
            if not blob:
                continue
            # cmdline/environ are NUL-separated.
            for part in blob.split("\x00"):
                if root_prefix in part or part.startswith("/tmp/"):
                    # Extract every absolute path-looking token.
                    for token in part.replace("\n", " ").split():
                        if "/tmp/" in token or token.startswith(root_prefix):
                            # Trim common trailing punctuation.
                            cleaned = token.strip("\"'`,;:&")
                            if cleaned.startswith("/tmp/") or cleaned.startswith(root_prefix):
                                _maybe_add(cleaned)
    return referenced


def _is_referenced(path: Path, referenced: Set[str]) -> bool:
    absolute = os.path.abspath(str(path))
    if absolute in referenced:
        return True
    prefix = absolute.rstrip("/") + "/"
    for item in referenced:
        if item == absolute or item.startswith(prefix):
            return True
        # Parent of an open file inside this directory.
        if absolute.startswith(os.path.abspath(item).rstrip("/") + "/"):
            return True
        # Directory referenced by a file path under it already handled.
        item_abs = os.path.abspath(item)
        if item_abs.startswith(prefix):
            return True
    return False


def discover_tmp_junk_paths(
    *,
    tmp_root: str = DEFAULT_TMP_ROOT,
    patterns: Sequence[str] = DEFAULT_PATTERNS,
) -> List[Path]:
    root = Path(tmp_root)
    if not root.is_dir():
        return []
    found: Dict[str, Path] = {}
    for pattern in patterns:
        for match in root.glob(pattern):
            # Never touch hidden systemd private dirs or unrelated /tmp files.
            name = match.name
            if name.startswith("systemd-private-"):
                continue
            found[str(match.resolve()) if match.exists() else str(match)] = match
    # Prefer deleting deepest paths first so files go before parents when both match.
    return sorted(found.values(), key=lambda p: len(str(p)), reverse=True)


def cleanup_goalbot_tmp_junk(
    *,
    tmp_root: str = DEFAULT_TMP_ROOT,
    patterns: Sequence[str] = DEFAULT_PATTERNS,
    min_age_seconds: float = DEFAULT_MIN_AGE_SECONDS,
    now: Optional[float] = None,
    dry_run: bool = False,
    referenced_paths: Optional[Iterable[str]] = None,
) -> TmpJunkCleanupReport:
    """Delete orphaned Goalbot temp junk that cannot affect a live worker."""

    clock = float(time.time() if now is None else now)
    report = TmpJunkCleanupReport(
        root=str(tmp_root),
        min_age_seconds=float(min_age_seconds),
    )
    referenced: Set[str]
    if referenced_paths is None:
        referenced = collect_referenced_tmp_paths(tmp_root)
    else:
        referenced = {os.path.abspath(str(item)) for item in referenced_paths}

    candidates = discover_tmp_junk_paths(tmp_root=tmp_root, patterns=patterns)
    report.scanned = len(candidates)
    deleted_set: Set[str] = set()

    for path in candidates:
        absolute = os.path.abspath(str(path))
        # Skip if a parent/child was already deleted in this pass.
        if any(
            absolute == kept or absolute.startswith(kept.rstrip("/") + "/")
            for kept in deleted_set
        ):
            continue
        try:
            stat = path.lstat()
        except OSError as exc:
            report.skipped_errors += 1
            report.errors.append(f"stat:{absolute}:{exc}")
            continue

        age = clock - float(stat.st_mtime)
        if age < float(min_age_seconds):
            report.skipped_young += 1
            continue
        if _is_referenced(path, referenced):
            report.skipped_in_use += 1
            continue

        size = _path_size_bytes(path)
        if dry_run:
            report.deleted += 1
            report.bytes_deleted += size
            report.deleted_paths.append(absolute)
            deleted_set.add(absolute)
            continue

        try:
            if path.is_symlink() or path.is_file():
                path.unlink()
            elif path.is_dir():
                shutil.rmtree(path)
            else:
                report.skipped_errors += 1
                report.errors.append(f"unsupported:{absolute}")
                continue
        except OSError as exc:
            report.skipped_errors += 1
            report.errors.append(f"delete:{absolute}:{exc}")
            continue

        report.deleted += 1
        report.bytes_deleted += size
        report.deleted_paths.append(absolute)
        deleted_set.add(absolute)

    return report


def format_cleanup_log_line(report: object) -> str:
    data = report.as_dict() if isinstance(report, TmpJunkCleanupReport) else dict(report)
    mb = float(data.get("bytes_deleted") or 0) / (1024.0 * 1024.0)
    return (
        "[TMP_JUNK_CLEANUP] "
        f"scanned={data.get('scanned', 0)} deleted={data.get('deleted', 0)} "
        f"bytes_mb={mb:.1f} skipped_young={data.get('skipped_young', 0)} "
        f"skipped_in_use={data.get('skipped_in_use', 0)} "
        f"skipped_errors={data.get('skipped_errors', 0)} "
        f"min_age_s={data.get('min_age_seconds', 0)}"
    )
