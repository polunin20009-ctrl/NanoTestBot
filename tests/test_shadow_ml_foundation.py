from __future__ import annotations

from shadow_ml.ml_foundation import (
    ML_FOUNDATION_KEY,
    attach_live_ml_predictions,
    attach_ml_foundation,
    build_ml_foundation,
    ml_foundation_feature_values,
    ml_foundation_probability,
)
from shadow_ml.nn_model import (
    NN_FEATURE_PROFILE,
    NN_FEATURE_PROFILE_LEGACY,
    _nn_base_probability,
    _nn_feature_values,
    _uses_ml_foundation,
)


def test_ml_foundation_prefers_rolling_primary_then_challengers() -> None:
    record = {
        "rolling_ml_primary": {
            "applied": True,
            "prob_next_15": 40.0,
            "prob_to90": 70.0,
            "model_status": "offline_ready",
        }
    }
    foundation = build_ml_foundation(
        static={"available": True, "next15": 0.41, "to90": 0.71},
        rolling={"available": True, "next15": 0.42, "to90": 0.72},
        rolling_primary={
            "available": True,
            "applied": True,
            "next15": 0.40,
            "to90": 0.70,
        },
    )
    attached = attach_ml_foundation(record, foundation)
    assert attached[ML_FOUNDATION_KEY]["rolling"]["to90"] == 0.72
    assert ml_foundation_probability(attached, "to90") == 0.70
    assert ml_foundation_probability(attached, "next15") == 0.40


def test_nn_base_uses_ml_when_profile_enabled() -> None:
    observation = {
        "probabilities": {
            "pre_ml_prob_to90": 55.0,
            "pre_ml_prob_next_15": 30.0,
            "prob_to90": 71.0,
            "prob_next_15": 40.0,
        },
        "rolling_ml_primary": {
            "applied": True,
            "prob_to90": 71.0,
            "prob_next_15": 40.0,
            "model_status": "offline_ready",
        },
    }
    observation = attach_live_ml_predictions(
        observation,
        static_prediction={
            "model_id": "static",
            "targets": {
                "to90": {"status": "ok", "calibrated_probability_pct": 68.0},
                "next15": {"status": "ok", "calibrated_probability_pct": 33.0},
            },
        },
        rolling_prediction={
            "model_id": "rolling",
            "targets": {
                "to90": {"status": "ok", "calibrated_probability_pct": 72.0},
                "next15": {"status": "ok", "calibrated_probability_pct": 41.0},
            },
        },
    )
    legacy = _nn_base_probability(observation, "to90", use_ml_foundation=False)
    modern = _nn_base_probability(observation, "to90", use_ml_foundation=True)
    assert abs(float(legacy) - 0.55) < 1e-9
    assert abs(float(modern) - 0.71) < 1e-9

    numeric, _categorical = _nn_feature_values(
        observation, "to90", include_ml_foundation=True
    )
    assert numeric["ml.rolling_primary.to90"] == 71.0
    assert numeric["ml.static.to90"] == 68.0
    assert numeric["ml.rolling.to90"] == 72.0
    assert abs(numeric["bot.pre_ml_prob_to90"] - 55.0) < 1e-9
    assert _uses_ml_foundation({"feature_profile": NN_FEATURE_PROFILE}) is True
    assert _uses_ml_foundation({"feature_profile": NN_FEATURE_PROFILE_LEGACY}) is False


def test_ml_foundation_features_mark_missing_slots() -> None:
    numeric, categorical = ml_foundation_feature_values({})
    assert numeric["ml.static.available"] == 0.0
    assert numeric["ml.rolling.available"] == 0.0
    assert numeric["ml.rolling_primary.available"] == 0.0
    assert categorical == {}
