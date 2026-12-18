"""Attach static/rolling shadow-ML scores as an NN foundation context.

Shadow-only helper: never applied to Telegram. Lets the NN residual sit on ML
probabilities when available, while still keeping the bot pre-ML values as
features for a future handoff.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, Mapping, MutableMapping, Optional

from . import model as core
from . import storage as store

ML_FOUNDATION_KEY = "shadow_ml_foundation"
ML_FOUNDATION_SCHEMA_VERSION = 1


def _as_mapping(value: Any) -> Dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def _score_from_prediction_payload(payload: Mapping[str, Any]) -> Optional[float]:
    if str(payload.get("status") or "") != "ok":
        return None
    for key in (
        "calibrated_probability_pct",
        "raw_probability_pct",
        "base_probability_pct",
    ):
        number = core._normalise_probability(payload.get(key))
        if number is not None:
            return number
    return None


def _scores_from_prediction_record(
    record: Mapping[str, Any],
) -> Dict[str, Optional[float]]:
    predictions = _as_mapping(record.get("predictions"))
    next15 = _score_from_prediction_payload(_as_mapping(predictions.get("next15")))
    to90 = _score_from_prediction_payload(_as_mapping(predictions.get("to90")))
    return {
        "next15": next15,
        "to90": to90,
        "model_id": str(record.get("model_id") or "") or None,
        "model_status": str(record.get("model_status") or "") or None,
        "available": bool(next15 is not None or to90 is not None),
    }


def _scores_from_live_prediction(
    prediction: Mapping[str, Any],
) -> Dict[str, Optional[float]]:
    targets = _as_mapping(prediction.get("targets"))
    next15 = _score_from_prediction_payload(_as_mapping(targets.get("next15")))
    to90 = _score_from_prediction_payload(_as_mapping(targets.get("to90")))
    return {
        "next15": next15,
        "to90": to90,
        "model_id": str(prediction.get("model_id") or "") or None,
        "model_status": None,
        "available": bool(next15 is not None or to90 is not None),
    }


def _scores_from_rolling_primary(record: Mapping[str, Any]) -> Dict[str, Any]:
    block = _as_mapping(record.get("rolling_ml_primary"))
    if not block:
        return {
            "available": False,
            "applied": False,
            "next15": None,
            "to90": None,
            "model_id": None,
            "model_status": None,
        }
    next15 = core._normalise_probability(block.get("prob_next_15"))
    to90 = core._normalise_probability(block.get("prob_to90"))
    return {
        "available": bool(next15 is not None or to90 is not None),
        "applied": bool(block.get("applied")),
        "next15": next15,
        "to90": to90,
        "model_id": str(block.get("model_id") or "") or None,
        "model_status": str(block.get("model_status") or "") or None,
    }


def build_ml_foundation(
    *,
    static: Optional[Mapping[str, Any]] = None,
    rolling: Optional[Mapping[str, Any]] = None,
    rolling_primary: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Normalise one foundation payload."""

    static_block = dict(static or {})
    rolling_block = dict(rolling or {})
    primary_block = dict(rolling_primary or {})
    return {
        "schema_version": ML_FOUNDATION_SCHEMA_VERSION,
        "static": {
            "available": bool(static_block.get("available")),
            "next15": static_block.get("next15"),
            "to90": static_block.get("to90"),
            "model_id": static_block.get("model_id"),
            "model_status": static_block.get("model_status"),
        },
        "rolling": {
            "available": bool(rolling_block.get("available")),
            "next15": rolling_block.get("next15"),
            "to90": rolling_block.get("to90"),
            "model_id": rolling_block.get("model_id"),
            "model_status": rolling_block.get("model_status"),
        },
        "rolling_primary": {
            "available": bool(primary_block.get("available")),
            "applied": bool(primary_block.get("applied")),
            "next15": primary_block.get("next15"),
            "to90": primary_block.get("to90"),
            "model_id": primary_block.get("model_id"),
            "model_status": primary_block.get("model_status"),
        },
    }


def foundation_from_observation(record: Mapping[str, Any]) -> Dict[str, Any]:
    existing = _as_mapping(record.get(ML_FOUNDATION_KEY))
    if existing.get("schema_version") == ML_FOUNDATION_SCHEMA_VERSION:
        return build_ml_foundation(
            static=_as_mapping(existing.get("static")),
            rolling=_as_mapping(existing.get("rolling")),
            rolling_primary=_as_mapping(existing.get("rolling_primary")),
        )
    return build_ml_foundation(
        rolling_primary=_scores_from_rolling_primary(record),
    )


def attach_ml_foundation(
    record: Mapping[str, Any],
    foundation: Mapping[str, Any],
) -> Dict[str, Any]:
    """Return a shallow copy with foundation attached."""

    payload = dict(record)
    payload[ML_FOUNDATION_KEY] = build_ml_foundation(
        static=_as_mapping(foundation.get("static")),
        rolling=_as_mapping(foundation.get("rolling")),
        rolling_primary=_as_mapping(foundation.get("rolling_primary")),
    )
    return payload


def attach_live_ml_predictions(
    record: Mapping[str, Any],
    *,
    static_prediction: Optional[Mapping[str, Any]] = None,
    rolling_prediction: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Attach live static/rolling challenger scores onto an observation."""

    return attach_ml_foundation(
        record,
        build_ml_foundation(
            static=(
                _scores_from_live_prediction(static_prediction)
                if isinstance(static_prediction, Mapping)
                else {"available": False}
            ),
            rolling=(
                _scores_from_live_prediction(rolling_prediction)
                if isinstance(rolling_prediction, Mapping)
                else {"available": False}
            ),
            rolling_primary=_scores_from_rolling_primary(record),
        ),
    )


def load_ml_foundation_index(
    *,
    static_predictions_path: Optional[str] = None,
    rolling_predictions_path: Optional[str] = None,
) -> Dict[str, Dict[str, Any]]:
    """Map observation_id -> foundation fragments from prediction journals."""

    index: Dict[str, Dict[str, Any]] = {}

    def ingest(path: Optional[str], slot: str) -> None:
        if not path:
            return
        for record in store.iter_prediction_records(path):
            observation_id = str(record.get("observation_id") or "").strip()
            if not observation_id:
                continue
            bucket = index.setdefault(
                observation_id,
                {"static": None, "rolling": None},
            )
            bucket[slot] = _scores_from_prediction_record(record)

    ingest(static_predictions_path, "static")
    ingest(rolling_predictions_path, "rolling")
    return index


def enrich_records_with_ml_foundation(
    records: Iterable[Mapping[str, Any]],
    *,
    static_predictions_path: Optional[str] = None,
    rolling_predictions_path: Optional[str] = None,
    foundation_index: Optional[Mapping[str, Mapping[str, Any]]] = None,
) -> list[Dict[str, Any]]:
    """Attach journal-joined ML scores onto training observations."""

    index = (
        dict(foundation_index)
        if foundation_index is not None
        else load_ml_foundation_index(
            static_predictions_path=static_predictions_path,
            rolling_predictions_path=rolling_predictions_path,
        )
    )
    enriched: list[Dict[str, Any]] = []
    for record in records:
        if not isinstance(record, Mapping):
            continue
        observation_id = str(
            record.get("observation_id") or record.get("observation_key") or ""
        ).strip()
        joined = _as_mapping(index.get(observation_id))
        foundation = build_ml_foundation(
            static=_as_mapping(joined.get("static")),
            rolling=_as_mapping(joined.get("rolling")),
            rolling_primary=_scores_from_rolling_primary(record),
        )
        enriched.append(attach_ml_foundation(record, foundation))
    return enriched


def ml_foundation_probability(
    record: Mapping[str, Any],
    target: str,
) -> Optional[float]:
    """Prefer rolling-primary, then rolling challenger, then static."""

    horizon = "next15" if target == "next15" else "to90"
    foundation = foundation_from_observation(record)
    primary = _as_mapping(foundation.get("rolling_primary"))
    if primary.get("available") and primary.get(horizon) is not None:
        return float(primary[horizon])
    rolling = _as_mapping(foundation.get("rolling"))
    if rolling.get("available") and rolling.get(horizon) is not None:
        return float(rolling[horizon])
    static = _as_mapping(foundation.get("static"))
    if static.get("available") and static.get(horizon) is not None:
        return float(static[horizon])
    return None


def ml_foundation_feature_values(
    record: Mapping[str, Any],
) -> tuple[Dict[str, float], Dict[str, str]]:
    """Explicit numeric/categorical ML foundation features."""

    foundation = foundation_from_observation(record)
    numeric: Dict[str, float] = {}
    categorical: Dict[str, str] = {}

    def add_block(prefix: str, block: Mapping[str, Any], *, include_applied: bool = False) -> None:
        numeric[f"{prefix}.available"] = float(bool(block.get("available")))
        if include_applied:
            numeric[f"{prefix}.applied"] = float(bool(block.get("applied")))
        for horizon in ("next15", "to90"):
            value = block.get(horizon)
            present = value is not None
            numeric[f"{prefix}.{horizon}_available"] = float(present)
            if present:
                numeric[f"{prefix}.{horizon}"] = float(value) * 100.0
        model_status = str(block.get("model_status") or "").strip()
        if model_status:
            categorical[f"{prefix}.model_status"] = model_status[:80]

    add_block("ml.static", _as_mapping(foundation.get("static")))
    add_block("ml.rolling", _as_mapping(foundation.get("rolling")))
    add_block(
        "ml.rolling_primary",
        _as_mapping(foundation.get("rolling_primary")),
        include_applied=True,
    )
    return numeric, categorical


__all__ = [
    "ML_FOUNDATION_KEY",
    "ML_FOUNDATION_SCHEMA_VERSION",
    "attach_live_ml_predictions",
    "attach_ml_foundation",
    "build_ml_foundation",
    "enrich_records_with_ml_foundation",
    "foundation_from_observation",
    "load_ml_foundation_index",
    "ml_foundation_feature_values",
    "ml_foundation_probability",
]
