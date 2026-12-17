#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, Optional

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from ops_status import evaluate_ops_status, render_ops_status_table


def _normalized_path(path: os.PathLike[str] | str) -> str:
    return os.path.normcase(os.path.realpath(os.path.abspath(os.fspath(path))))


def _assert_safe_output(output: Path, root: Path) -> None:
    protected = {
        _normalized_path(root / "data" / "observation_history.jsonl"),
        _normalized_path(root / "stats" / "shadow_ml_model.json"),
        _normalized_path(root / "stats" / "shadow_ml_rolling_model.json"),
        _normalized_path(root / "stats" / "shadow_ml_nn_model.json"),
        _normalized_path(root / "stats" / "shadow_nn_policy.json"),
        _normalized_path(root / "stats" / "automatic_publication_champion.json"),
        _normalized_path(root / "stats" / "research_health.json"),
        _normalized_path(root / "stats" / "signal_reputation.json"),
    }
    if _normalized_path(output) in protected:
        raise ValueError("ops status output cannot replace a protected source file")


def _write_json_atomic(output: Path, payload: Dict[str, Any]) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{output.name}.",
        suffix=".tmp",
        dir=str(output.parent),
    )
    path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
        os.replace(path, output)
    finally:
        if path.exists():
            path.unlink(missing_ok=True)


def _read_meminfo_mb() -> Dict[str, float]:
    text = Path("/proc/meminfo").read_text(encoding="utf-8")
    values: Dict[str, float] = {}
    for line in text.splitlines():
        match = re.match(r"^(MemAvailable|SwapTotal|SwapFree):\s+(\d+)\s+kB$", line)
        if not match:
            continue
        values[match.group(1)] = float(match.group(2)) / 1024.0
    available = values.get("MemAvailable")
    swap_total = values.get("SwapTotal", 0.0)
    swap_free = values.get("SwapFree", 0.0)
    return {
        "available_mb": None if available is None else round(available, 1),
        "swap_used_mb": round(max(0.0, swap_total - swap_free), 1),
    }


def _service_active(unit: str) -> Dict[str, Any]:
    try:
        completed = subprocess.run(
            ["systemctl", "is-active", unit],
            check=False,
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return {"unit": unit, "active": None, "error": str(exc)}
    return {
        "unit": unit,
        "active": (completed.stdout or "").strip() or None,
        "returncode": int(completed.returncode),
    }


def _runtime_snapshot(service_unit: str) -> Dict[str, Any]:
    runtime: Dict[str, Any] = {}
    try:
        runtime["memory"] = _read_meminfo_mb()
    except OSError as exc:
        runtime["memory_error"] = str(exc)
    runtime["service"] = _service_active(service_unit)
    return runtime


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Build a read-only ok/watch/fix ops status board from existing "
            "champion/research/shadow-ml reports."
        )
    )
    parser.add_argument("--root", type=Path, default=ROOT_DIR)
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="optional JSON output (default: stats/ops_status.json when --write)",
    )
    parser.add_argument(
        "--write",
        action="store_true",
        help="write JSON report to --output / stats/ops_status.json",
    )
    parser.add_argument(
        "--service-unit",
        default=os.environ.get("OPS_STATUS_SERVICE_UNIT", "goalbot-test.service"),
    )
    parser.add_argument(
        "--include-skipped",
        action="store_true",
        help="include skipped rows in the printed table",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="print JSON instead of the Markdown table",
    )
    args = parser.parse_args(argv)

    root = args.root.resolve()
    report = evaluate_ops_status(
        root,
        runtime=_runtime_snapshot(str(args.service_unit)),
    )
    if args.write or args.output is not None:
        output = args.output or (root / "stats" / "ops_status.json")
        try:
            _assert_safe_output(output, root)
        except ValueError as exc:
            parser.error(str(exc))
        _write_json_atomic(output, report)
        report["written"] = str(output)

    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(
            render_ops_status_table(
                report, include_skipped=bool(args.include_skipped)
            )
        )
        if report.get("written"):
            print(f"\nWrote {report['written']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
