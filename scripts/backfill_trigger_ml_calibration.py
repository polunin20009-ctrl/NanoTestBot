#!/usr/bin/env python3
"""Backfill missing ml.rolling.prob_to90 onto wide-research triggers.

Older discovery rows only stored clause matches (often bot.prob_to90 +
ml.rolling.prob_next_15). Dual calibration needs ml.rolling.prob_to90 too.
This script joins trigger observation_ids to shadow rolling-ML predictions and
fills only missing calibration_inputs keys.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Iterator, Mapping

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from wide_research.prob_threshold_calibration import (  # noqa: E402
    extract_rolling_ml_prob_to90,
    rolling_ml_probs_from_prediction_record,
)
from wide_research.store import WideResearchStore  # noqa: E402


def _iter_jsonl_records(path: Path) -> Iterator[dict[str, Any]]:
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            text = line.strip()
            if not text:
                continue
            try:
                payload = json.loads(text)
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict):
                yield payload


def load_rolling_ml_by_observation(
    prediction_path: Path,
) -> dict[str, dict[str, float]]:
    """Map observation_id -> rolling ML calibration probabilities."""

    by_oid: dict[str, dict[str, float]] = {}
    for record in _iter_jsonl_records(prediction_path):
        oid = str(record.get("observation_id") or "").strip()
        if not oid:
            continue
        probs = rolling_ml_probs_from_prediction_record(record)
        if not probs:
            continue
        # Prefer the first causal record; do not overwrite richer existing maps
        # with emptier ones.
        current = by_oid.get(oid) or {}
        merged = dict(current)
        for key, value in probs.items():
            merged.setdefault(key, value)
        by_oid[oid] = merged
    return by_oid


def backfill_store(
    *,
    store: WideResearchStore,
    predictions: Mapping[str, Mapping[str, float]],
    dry_run: bool = False,
) -> dict[str, int]:
    updated = 0
    missing_pred = 0
    already = 0
    scanned = 0
    for trigger in store.list_triggers():
        scanned += 1
        if extract_rolling_ml_prob_to90(trigger.get("input") or {}) is not None:
            already += 1
            continue
        oid = str(trigger.get("observation_id") or "").strip()
        probs = dict(predictions.get(oid) or {})
        if "ml.rolling.prob_to90" not in probs:
            missing_pred += 1
            continue
        if dry_run:
            updated += 1
            continue
        changed = store.enrich_trigger_calibration_inputs(
            phase_id=str(trigger.get("phase_id") or ""),
            rule_id=str(trigger.get("rule_id") or ""),
            fixture_id=trigger.get("fixture_id"),
            observation_id=oid,
            calibration_inputs=probs,
        )
        if changed:
            updated += 1
    return {
        "scanned": scanned,
        "already_had_ml_to90": already,
        "updated": updated,
        "missing_prediction": missing_pred,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--db",
        action="append",
        dest="dbs",
        required=True,
        help="Wide-research sqlite path (repeatable)",
    )
    parser.add_argument(
        "--predictions",
        default=str(ROOT / "data" / "shadow_ml_rolling_predictions.jsonl"),
        help="Rolling shadow-ML predictions JSONL",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Count repairs without writing",
    )
    args = parser.parse_args(argv)

    prediction_path = Path(args.predictions)
    if not prediction_path.is_file():
        raise SystemExit(f"predictions file not found: {prediction_path}")
    predictions = load_rolling_ml_by_observation(prediction_path)
    print(f"loaded_rolling_ml_observations={len(predictions)}")

    for db_path in args.dbs:
        store = WideResearchStore(db_path)
        report = backfill_store(
            store=store,
            predictions=predictions,
            dry_run=bool(args.dry_run),
        )
        print(json.dumps({"db": db_path, "dry_run": bool(args.dry_run), **report}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
