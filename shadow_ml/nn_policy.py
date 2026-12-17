"""Shadow-only NN publish policies: max hit-rate and hit/volume balance.

Takes calibrated NN publish (or to90) scores and fits two decision thresholds
from resolved outcomes. Nothing here is applied to Telegram or production.
"""

from __future__ import annotations

import math
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from . import storage as store

POLICY_ARTIFACT_TYPE = "shadow_nn_policy"
POLICY_ARTIFACT_ROLE = "nn_policy_challenger"
POLICY_ALGORITHM_VERSION = "nn_policy_threshold_v1"
POLICY_RECORD_TYPE = "shadow_nn_policy_decision"
POLICY_MODES = ("max_hit", "balance")
DEFAULT_SCORE_FIELD = "publish.calibrated_probability_pct"
DEFAULT_LABEL_FIELD = "goal_to90_normal_time"


@dataclass(frozen=True)
class ShadowNNPolicyConfig:
    """Threshold-search knobs for the two shadow policy modes."""

    min_accepted: int = 30
    threshold_min_pct: float = 50.0
    threshold_max_pct: float = 95.0
    threshold_step_pct: float = 0.5
    # Kept for F-beta reporting / fallback when the lift band is empty.
    balance_hit_weight: float = 0.65
    # Require hit-rate at least this fraction of the way from the sample base
    # rate to the max-hit rate, then maximize coverage inside that band.
    balance_hit_lift: float = 0.45
    score_field: str = DEFAULT_SCORE_FIELD
    label_field: str = DEFAULT_LABEL_FIELD
    min_fit_examples: int = 80


def _utc_now_iso(value: Any = None) -> str:
    if value is None:
        now = datetime.now(timezone.utc)
    elif isinstance(value, datetime):
        now = value
    else:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        now = datetime.fromisoformat(text)
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("timestamps must be timezone-aware")
    return now.astimezone(timezone.utc).isoformat().replace("+00:00", "+00:00")


def _finite_float(value: Any) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return number


def _as_mapping(value: Any) -> Dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def _threshold_grid(config: ShadowNNPolicyConfig) -> List[float]:
    start = float(config.threshold_min_pct)
    stop = float(config.threshold_max_pct)
    step = float(config.threshold_step_pct)
    if step <= 0 or stop < start:
        return []
    values: List[float] = []
    current = start
    # Inclusive upper bound with stable rounding.
    while current <= stop + 1e-9:
        values.append(round(current, 6))
        current += step
    return values


def evaluate_threshold(
    examples: Sequence[Tuple[float, bool]],
    threshold_pct: float,
    *,
    total_positives: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """Score one accept-threshold on labeled (score_pct, hit) pairs."""
    if not examples:
        return None
    accepted = [label for score, label in examples if score >= threshold_pct]
    if not accepted:
        return None
    hits = sum(1 for label in accepted if label)
    accepted_n = len(accepted)
    total_n = len(examples)
    positives = (
        int(total_positives)
        if total_positives is not None
        else sum(1 for _score, label in examples if label)
    )
    hit_rate = hits / accepted_n
    coverage = accepted_n / total_n
    recall = (hits / positives) if positives > 0 else 0.0
    return {
        "threshold_pct": float(threshold_pct),
        "accepted": accepted_n,
        "hits": hits,
        "misses": accepted_n - hits,
        "hit_rate": round(hit_rate, 9),
        "coverage": round(coverage, 9),
        "recall": round(recall, 9),
        "total_examples": total_n,
        "total_positives": positives,
    }


def _balance_score(
    hit_rate: float,
    recall: float,
    *,
    hit_weight: float,
) -> float:
    """F-beta style score: precision=hit_rate, recall=share of true goals kept."""
    weight = min(1.0, max(0.0, float(hit_weight)))
    # Map hit_weight to beta where higher weight favors precision (hit-rate).
    # weight=1 -> beta->0 (precision only); weight=0.5 -> beta=1 (F1);
    # weight=0 -> beta->inf (recall only).
    if weight >= 1.0:
        return max(0.0, hit_rate)
    if weight <= 0.0:
        return max(0.0, recall)
    beta = (1.0 - weight) / weight
    beta2 = beta * beta
    precision = max(0.0, hit_rate)
    rec = max(0.0, recall)
    denom = (beta2 * precision) + rec
    if denom <= 0.0:
        return 0.0
    return (1.0 + beta2) * precision * rec / denom


def fit_max_hit_mode(
    examples: Sequence[Tuple[float, bool]],
    config: Optional[ShadowNNPolicyConfig] = None,
) -> Optional[Dict[str, Any]]:
    """Pick the threshold with the highest empirical hit-rate among accepts."""
    policy = config or ShadowNNPolicyConfig()
    total_positives = sum(1 for _score, label in examples if label)
    best: Optional[Dict[str, Any]] = None
    best_key: Optional[Tuple[float, float, float]] = None
    for threshold in _threshold_grid(policy):
        metrics = evaluate_threshold(
            examples, threshold, total_positives=total_positives
        )
        if metrics is None:
            continue
        if int(metrics["accepted"]) < int(policy.min_accepted):
            continue
        key = (
            float(metrics["hit_rate"]),
            float(metrics["threshold_pct"]),
            float(metrics["coverage"]),
        )
        if best_key is None or key > best_key:
            best_key = key
            best = {
                **metrics,
                "mode": "max_hit",
                "objective_score": round(float(metrics["hit_rate"]), 9),
                "selection": {
                    "primary": "hit_rate",
                    "tie_break": ["threshold_pct", "coverage"],
                    "min_accepted": int(policy.min_accepted),
                },
            }
    return best


def fit_balance_mode(
    examples: Sequence[Tuple[float, bool]],
    config: Optional[ShadowNNPolicyConfig] = None,
) -> Optional[Dict[str, Any]]:
    """Pick a threshold between base-rate and max-hit, maximizing coverage.

    Requires ``hit_rate >= base_rate + lift * (max_hit_rate - base_rate)``,
    then maximizes coverage (volume). Falls back to F-beta if the band is empty.
    """
    policy = config or ShadowNNPolicyConfig()
    total_positives = sum(1 for _score, label in examples if label)
    total_n = len(examples)
    base_rate = (total_positives / total_n) if total_n else 0.0
    candidates: List[Dict[str, Any]] = []
    for threshold in _threshold_grid(policy):
        metrics = evaluate_threshold(
            examples, threshold, total_positives=total_positives
        )
        if metrics is None:
            continue
        if int(metrics["accepted"]) < int(policy.min_accepted):
            continue
        candidates.append(metrics)
    if not candidates:
        return None

    max_hit_rate = max(float(row["hit_rate"]) for row in candidates)
    lift = min(1.0, max(0.0, float(policy.balance_hit_lift)))
    hit_floor = base_rate + lift * (max_hit_rate - base_rate)
    band = [
        row for row in candidates if float(row["hit_rate"]) + 1e-12 >= hit_floor
    ]
    selection_primary = "coverage_under_hit_lift"
    pool = band
    if not pool:
        selection_primary = "f_beta_fallback"
        pool = candidates

    best: Optional[Dict[str, Any]] = None
    best_key: Optional[Tuple[float, float, float]] = None
    for metrics in pool:
        if selection_primary == "coverage_under_hit_lift":
            objective = float(metrics["coverage"])
            key = (
                objective,
                float(metrics["hit_rate"]),
                -float(metrics["threshold_pct"]),
            )
        else:
            objective = _balance_score(
                float(metrics["hit_rate"]),
                float(metrics["recall"]),
                hit_weight=policy.balance_hit_weight,
            )
            key = (
                objective,
                float(metrics["hit_rate"]),
                float(metrics["recall"]),
            )
        if best_key is None or key > best_key:
            best_key = key
            best = {
                **metrics,
                "mode": "balance",
                "objective_score": round(objective, 9),
                "selection": {
                    "primary": selection_primary,
                    "hit_floor": round(hit_floor, 9),
                    "base_rate": round(base_rate, 9),
                    "max_hit_rate": round(max_hit_rate, 9),
                    "hit_lift": lift,
                    "hit_weight": float(policy.balance_hit_weight),
                    "min_accepted": int(policy.min_accepted),
                },
            }
    return best


def _extract_score_pct(prediction_record: Mapping[str, Any]) -> Optional[float]:
    predictions = _as_mapping(prediction_record.get("predictions"))
    publish = _as_mapping(predictions.get("publish"))
    to90 = _as_mapping(predictions.get("to90"))
    for payload in (publish, to90):
        score = _finite_float(payload.get("calibrated_probability_pct"))
        if score is not None:
            return score
    return None


def _label_from_outcome_payload(payload: Any) -> Optional[bool]:
    if isinstance(payload, (bytes, bytearray)):
        try:
            import json

            payload = json.loads(payload.decode("utf-8"))
        except (ValueError, TypeError, UnicodeDecodeError):
            return None
    if isinstance(payload, str):
        try:
            import json

            payload = json.loads(payload)
        except (ValueError, TypeError):
            return None
    wrap = _as_mapping(payload)
    outcome = _as_mapping(wrap.get("outcome")) if "outcome" in wrap else wrap
    if str(outcome.get("status") or "") != "resolved":
        return None
    if outcome.get("goal_to90_normal_time") is not None:
        return bool(outcome.get("goal_to90_normal_time"))
    if outcome.get("goal_to90") is not None:
        return bool(outcome.get("goal_to90"))
    return None


def load_outcome_labels_from_reconcile_db(
    db_path: str,
    observation_ids: Sequence[str],
) -> Dict[str, bool]:
    """Map observation_id -> goal_to90 label from the reconcile sidecar."""
    labels: Dict[str, bool] = {}
    if not observation_ids:
        return labels
    uri = f"file:{db_path}?mode=ro"
    connection = sqlite3.connect(uri, uri=True)
    try:
        cursor = connection.cursor()
        chunk = 500
        for offset in range(0, len(observation_ids), chunk):
            batch = [
                str(value)
                for value in observation_ids[offset : offset + chunk]
                if str(value or "").strip()
            ]
            if not batch:
                continue
            placeholders = ",".join("?" * len(batch))
            rows = cursor.execute(
                "SELECT observation_id, outcome_payload "
                "FROM observation_records "
                f"WHERE observation_id IN ({placeholders})",
                batch,
            ).fetchall()
            for observation_id, outcome_payload in rows:
                label = _label_from_outcome_payload(outcome_payload)
                if label is not None:
                    labels[str(observation_id)] = label
    finally:
        connection.close()
    return labels


def collect_scored_examples_from_nn_predictions(
    prediction_path: str,
    *,
    outcome_labels: Optional[Mapping[str, bool]] = None,
    reconcile_db_path: Optional[str] = None,
) -> List[Tuple[float, bool]]:
    """Join NN prediction journal scores with resolved to90 labels."""
    records = list(store.iter_prediction_records(prediction_path))
    observation_ids = [
        str(record.get("observation_id") or "").strip()
        for record in records
        if str(record.get("observation_id") or "").strip()
    ]
    labels: Dict[str, bool] = dict(outcome_labels or {})
    missing = [oid for oid in observation_ids if oid not in labels]
    if missing and reconcile_db_path:
        labels.update(
            load_outcome_labels_from_reconcile_db(reconcile_db_path, missing)
        )
    examples: List[Tuple[float, bool]] = []
    for record in records:
        observation_id = str(record.get("observation_id") or "").strip()
        if not observation_id or observation_id not in labels:
            continue
        score = _extract_score_pct(record)
        if score is None:
            continue
        examples.append((score, bool(labels[observation_id])))
    return examples


def fit_shadow_nn_policy(
    examples: Sequence[Tuple[float, bool]],
    *,
    config: Optional[ShadowNNPolicyConfig] = None,
    now: Any = None,
    source: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Fit both policy modes and return a shadow-only artifact."""
    policy = config or ShadowNNPolicyConfig()
    created_at = _utc_now_iso(now)
    max_hit = fit_max_hit_mode(examples, policy)
    balance = fit_balance_mode(examples, policy)
    ready_modes = sum(1 for mode in (max_hit, balance) if mode is not None)
    status = "offline_ready" if ready_modes == 2 else (
        "collecting" if examples else "empty"
    )
    if len(examples) < int(policy.min_fit_examples):
        status = "collecting"
    base_rate = (
        sum(1 for _score, label in examples if label) / len(examples)
        if examples
        else None
    )
    artifact = {
        "schema_version": 1,
        "artifact_type": POLICY_ARTIFACT_TYPE,
        "artifact_role": POLICY_ARTIFACT_ROLE,
        "algorithm_version": POLICY_ALGORITHM_VERSION,
        "shadow_only": True,
        "production_applied": False,
        "status": status,
        "created_at_utc": created_at,
        "score_field": policy.score_field,
        "label_field": policy.label_field,
        "config": {
            "min_accepted": int(policy.min_accepted),
            "threshold_min_pct": float(policy.threshold_min_pct),
            "threshold_max_pct": float(policy.threshold_max_pct),
            "threshold_step_pct": float(policy.threshold_step_pct),
            "balance_hit_weight": float(policy.balance_hit_weight),
            "balance_hit_lift": float(policy.balance_hit_lift),
            "min_fit_examples": int(policy.min_fit_examples),
        },
        "fit_summary": {
            "examples": len(examples),
            "positive_rate": (
                None if base_rate is None else round(base_rate, 9)
            ),
            "modes_ready": ready_modes,
        },
        "modes": {
            "max_hit": max_hit,
            "balance": balance,
        },
        "source": dict(source or {}),
    }
    return artifact


def decide_shadow_nn_policy(
    artifact: Mapping[str, Any],
    score_pct: float,
) -> Dict[str, Any]:
    """Apply fitted thresholds to one score; never production-applied."""
    score = _finite_float(score_pct)
    modes_out: Dict[str, Any] = {}
    source_modes = _as_mapping(artifact.get("modes"))
    for mode_name in POLICY_MODES:
        mode = _as_mapping(source_modes.get(mode_name))
        threshold = _finite_float(mode.get("threshold_pct"))
        if score is None or threshold is None:
            modes_out[mode_name] = {
                "status": "unavailable",
                "recommend": None,
                "threshold_pct": threshold,
                "score_pct": score,
            }
            continue
        recommend = bool(score >= threshold)
        modes_out[mode_name] = {
            "status": "ok",
            "recommend": recommend,
            "threshold_pct": threshold,
            "score_pct": score,
            "delta_to_threshold_pp": round(score - threshold, 6),
            "fit_hit_rate": mode.get("hit_rate"),
            "fit_coverage": mode.get("coverage"),
            "fit_accepted": mode.get("accepted"),
        }
    ok_modes = sum(
        1
        for payload in modes_out.values()
        if str(payload.get("status") or "") == "ok"
    )
    if ok_modes == len(POLICY_MODES):
        status = "ok"
    elif ok_modes:
        status = "partial"
    else:
        status = "unavailable"
    return {
        "status": status,
        "shadow_only": True,
        "production_applied": False,
        "score_pct": score,
        "score_field": artifact.get("score_field") or DEFAULT_SCORE_FIELD,
        "modes": modes_out,
        "policy_status": artifact.get("status"),
        "algorithm_version": artifact.get("algorithm_version"),
        "created_at_utc": artifact.get("created_at_utc"),
    }


def build_policy_decision_record(
    *,
    observation_id: str,
    fixture_id: Any,
    minute: Any,
    score_pct: float,
    decision: Mapping[str, Any],
    nn_model_id: Optional[str] = None,
    nn_prediction_key: Optional[str] = None,
    created_at_utc: Optional[str] = None,
) -> Dict[str, Any]:
    """Journal row for one dual-mode shadow policy decision."""
    created = created_at_utc or _utc_now_iso()
    policy_key = (
        f"nn_policy:{observation_id}:"
        f"{decision.get('algorithm_version') or POLICY_ALGORITHM_VERSION}:"
        f"{decision.get('created_at_utc') or 'na'}"
    )
    return {
        "record_type": POLICY_RECORD_TYPE,
        "artifact_role": POLICY_ARTIFACT_ROLE,
        "algorithm_version": decision.get("algorithm_version")
        or POLICY_ALGORITHM_VERSION,
        "prediction_key": policy_key,
        "observation_id": str(observation_id),
        "fixture_id": fixture_id,
        "minute": minute,
        "created_at_utc": created,
        "nn_model_id": nn_model_id,
        "nn_prediction_key": nn_prediction_key,
        "score_pct": _finite_float(score_pct),
        "score_field": decision.get("score_field") or DEFAULT_SCORE_FIELD,
        "policy_status": decision.get("policy_status"),
        "decision_status": decision.get("status"),
        "modes": _as_mapping(decision.get("modes")),
        "shadow_only": True,
        "production_applied": False,
    }


def summarize_policy_artifact(artifact: Mapping[str, Any]) -> Dict[str, Any]:
    """Compact metrics for ops / logging."""
    modes = _as_mapping(artifact.get("modes"))
    summary: Dict[str, Any] = {
        "status": artifact.get("status"),
        "examples": _as_mapping(artifact.get("fit_summary")).get("examples"),
        "production_applied": bool(artifact.get("production_applied")),
        "shadow_only": bool(artifact.get("shadow_only", True)),
        "modes": {},
    }
    for mode_name in POLICY_MODES:
        mode = _as_mapping(modes.get(mode_name))
        if not mode:
            summary["modes"][mode_name] = None
            continue
        summary["modes"][mode_name] = {
            "threshold_pct": mode.get("threshold_pct"),
            "hit_rate": mode.get("hit_rate"),
            "coverage": mode.get("coverage"),
            "recall": mode.get("recall"),
            "accepted": mode.get("accepted"),
            "objective_score": mode.get("objective_score"),
        }
    return summary


__all__ = [
    "POLICY_ALGORITHM_VERSION",
    "POLICY_ARTIFACT_ROLE",
    "POLICY_ARTIFACT_TYPE",
    "POLICY_MODES",
    "POLICY_RECORD_TYPE",
    "ShadowNNPolicyConfig",
    "build_policy_decision_record",
    "collect_scored_examples_from_nn_predictions",
    "decide_shadow_nn_policy",
    "evaluate_threshold",
    "fit_balance_mode",
    "fit_max_hit_mode",
    "fit_shadow_nn_policy",
    "load_outcome_labels_from_reconcile_db",
    "summarize_policy_artifact",
]
