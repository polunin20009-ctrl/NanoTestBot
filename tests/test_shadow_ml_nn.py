from __future__ import annotations

import json

from shadow_ml import model as core
from shadow_ml.nn_model import (
    NN_ALGORITHM_VERSION,
    NN_ARTIFACT_TYPE,
    NN_TARGET_NAMES,
    ShadowNNTrainingKnobs,
    _publish_feature_values,
    predict_shadow_nn,
    train_shadow_nn_model,
)
from tests.test_shadow_ml_model import _observation, _small_config, _training_rows


def _nn_config(**overrides) -> core.ShadowMLConfig:
    values = {
        "readiness_min_logloss_improvement": 0.0,
        "readiness_min_brier_improvement": 0.0,
        "max_epochs": 40,
    }
    values.update(overrides)
    return _small_config(**values)


def _nn_knobs(**overrides) -> ShadowNNTrainingKnobs:
    values = {"hidden_size": 4}
    values.update(overrides)
    return ShadowNNTrainingKnobs(**values)


def test_nn_trains_deterministic_artifact_and_predicts() -> None:
    rows = _training_rows(20)
    config = _nn_config()
    now = "2026-03-01T00:00:00+00:00"

    knobs = _nn_knobs()
    first = train_shadow_nn_model(rows, config=config, knobs=knobs, now=now)
    second = train_shadow_nn_model(rows, config=config, knobs=knobs, now=now)

    assert first == second
    json.dumps(first, allow_nan=False)
    assert first["artifact_type"] == NN_ARTIFACT_TYPE
    assert first["algorithm_version"] == NN_ALGORITHM_VERSION
    assert first["production_applied"] is False
    assert len(first["checksum_sha256"]) == 64

    for target in NN_TARGET_NAMES:
        target_model = first["targets"][target]
        assert target_model["trained"] is True
        assert target_model["model"]["kind"] == "residual_mlp"
        assert target_model["production_applied"] is False

    observation = _observation(99, next15=True, to90=True)
    observation["decision"] = {
        "selected_prob_to90_threshold": 83.0,
        "threshold_next15": 35.0,
        "passes_next15": True,
        "passes_dynamic_to90": False,
        "final_decision": "BLOCK",
    }
    observation["gates"] = {"live_gate_passed": True, "readiness_passed": True}
    prediction = predict_shadow_nn(first, observation)
    assert prediction["production_applied"] is False
    assert prediction["status"] in {"ok", "partial"}
    for target in NN_TARGET_NAMES:
        payload = prediction["targets"][target]
        assert payload["status"] == "ok"
        assert payload["calibrated_probability_pct"] is not None
    assert "recommend_publish" in prediction["targets"]["publish"]


def test_zero_output_weights_stay_near_baseline_probability() -> None:
    observation = _observation(3, next15=True, to90=True)
    artifact = {
        "artifact_type": NN_ARTIFACT_TYPE,
        "artifact_role": "nn_challenger",
        "feature_profile": "incumbent_features_v1",
        "schema_version": core.ARTIFACT_SCHEMA_VERSION,
        "algorithm_version": NN_ALGORITHM_VERSION,
        "feature_schema_version": core.FEATURE_SCHEMA_VERSION,
        "model_id": "shadow_ml_nn:test",
        "training_contract": {
            "key": core.LEGACY_FEATURE_CONTRACT_KEY,
            "payload": {"kind": "legacy_or_missing"},
        },
        "config": {"probability_epsilon": 1e-4},
        "targets": {},
    }
    trained = train_shadow_nn_model(
        _training_rows(20),
        config=_nn_config(max_epochs=1),
        knobs=_nn_knobs(hidden_size=2),
        now="2026-03-01T00:00:00+00:00",
    )
    for target in NN_TARGET_NAMES:
        target_block = trained["targets"][target]
        model_payload = target_block["model"]
        model_payload["output_weights"] = [0.0] * int(model_payload["hidden_size"])
        model_payload["intercept"] = 0.0
        artifact["targets"][target] = {
            **target_block,
            "trained": True,
            "status": "offline_ready",
            "model": model_payload,
            "calibration": {
                "status": "identity",
                "slope": 1.0,
                "intercept": 0.0,
            },
        }
    artifact = core._with_checksum(artifact)

    prediction = predict_shadow_nn(artifact, observation)
    to90 = prediction["targets"]["to90"]
    assert to90["status"] == "ok"
    assert (
        abs(
            float(to90["raw_probability_pct"])
            - float(to90["base_probability_pct"])
        )
        < 0.5
    )


def test_publish_features_see_thresholds_not_bot_verdict() -> None:
    observation = _observation(3, next15=True, to90=True)
    observation["decision"] = {
        "selected_prob_to90_threshold": 85.5,
        "threshold_next15": 35.0,
        "decision_margin_to90": -4.2,
        "passes_dynamic_to90": False,
        "final_decision": "ALLOW",
        "block_reason": "until_end",
        "active_publication_allow": True,
    }
    observation["telegram"] = {"send_ok": True, "message_id": 99}
    observation["gates"] = {"live_gate_passed": True, "readiness_passed": True}

    numeric, categorical = _publish_feature_values(observation)
    assert numeric["decision.selected_prob_to90_threshold"] == 85.5
    assert numeric["decision.threshold_next15"] == 35.0
    assert numeric["gates.live_gate_passed"] == 1.0
    assert "decision.final_decision" not in categorical
    assert "decision.final_decision" not in numeric
    assert "decision.block_reason" not in categorical
    assert not any(key.startswith("telegram") for key in numeric)
    assert not any(key.startswith("telegram") for key in categorical)


def test_publish_feature_budget_is_capped_deterministically() -> None:
    observation = _observation(7, next15=True, to90=True)
    observation["decision"] = {
        f"threshold_{index}": float(index) for index in range(80)
    }
    observation["gates"] = {
        f"gate_{index}": index % 2 == 0 for index in range(40)
    }
    knobs = _nn_knobs(
        max_publish_extra_numeric=8,
        max_publish_extra_categorical=4,
    )
    first_numeric, first_categorical = _publish_feature_values(
        observation, knobs=knobs, include_ml_foundation=False
    )
    second_numeric, second_categorical = _publish_feature_values(
        observation, knobs=knobs, include_ml_foundation=False
    )
    base_numeric, base_categorical = core._feature_values(observation)
    extra_numeric = sorted(
        key for key in first_numeric if key not in base_numeric
    )
    extra_categorical = sorted(
        key for key in first_categorical if key not in base_categorical
    )
    assert len(extra_numeric) <= 8
    assert len(extra_categorical) <= 4
    assert first_numeric == second_numeric
    assert first_categorical == second_categorical


def test_nn_training_keeps_caller_rows_unless_release_requested() -> None:
    rows = _training_rows(20)
    original_count = len(rows)
    train_shadow_nn_model(
        rows,
        config=_nn_config(max_epochs=1),
        knobs=_nn_knobs(hidden_size=2),
        now="2026-03-01T00:00:00+00:00",
    )
    assert len(rows) == original_count

    released = list(rows)
    train_shadow_nn_model(
        released,
        config=_nn_config(max_epochs=1),
        knobs=_nn_knobs(hidden_size=2),
        now="2026-03-01T00:00:00+00:00",
        release_input_records=True,
    )
    assert released == []


def test_nn_span_gate_can_follow_the_training_window() -> None:
    rows = _training_rows(20)
    blocked = train_shadow_nn_model(
        rows,
        config=_nn_config(offline_ready_min_span_days=56.0, max_epochs=1),
        knobs=_nn_knobs(hidden_size=2),
        now="2026-03-01T00:00:00+00:00",
    )
    allowed = train_shadow_nn_model(
        rows,
        config=_nn_config(offline_ready_min_span_days=18.0, max_epochs=1),
        knobs=_nn_knobs(hidden_size=2),
        now="2026-03-01T00:00:00+00:00",
    )
    for target in NN_TARGET_NAMES:
        assert "offline_min_span_days" in blocked["targets"][target]["readiness_reasons"]
        assert "offline_min_span_days" not in allowed["targets"][target]["readiness_reasons"]
    assert blocked["config"]["offline_ready_min_span_days"] == 56.0
    assert allowed["config"]["offline_ready_min_span_days"] == 18.0


def test_nn_config_span_stays_inside_lookback_and_static_gate_is_unchanged(
    monkeypatch,
) -> None:
    import NanoTest as bot

    nn_config = bot._shadow_nn_config()
    static_config = bot._shadow_ml_config()
    assert nn_config.offline_ready_min_span_days == (
        bot.SHADOW_ML_NN_OFFLINE_READY_MIN_HISTORY_DAYS
    )
    assert nn_config.offline_ready_min_span_days < bot.SHADOW_ML_NN_TRAIN_LOOKBACK_DAYS
    assert static_config.offline_ready_min_span_days == (
        bot.SHADOW_ML_OFFLINE_READY_MIN_HISTORY_DAYS
    )
    assert static_config.offline_ready_min_span_days == 56.0

    monkeypatch.setattr(bot, "SHADOW_ML_NN_OFFLINE_READY_MIN_HISTORY_DAYS", 56.0)
    monkeypatch.setattr(bot, "SHADOW_ML_NN_TRAIN_LOOKBACK_DAYS", 30.0)
    assert bot._shadow_nn_offline_ready_min_span_days() == 29.0


def test_local_nn_trainer_joins_ml_journals_and_uses_nn_span(
    monkeypatch, tmp_path
) -> None:
    import NanoTest as bot

    captured = {}
    artifact = {
        "artifact_type": bot.NN_ARTIFACT_TYPE,
        "artifact_role": bot.NN_ARTIFACT_ROLE,
        "feature_profile": bot.NN_FEATURE_PROFILE,
        "model_id": "nn-local",
        "production_applied": False,
        "status": "collecting",
        "training_summary": {"span_days": 21.0},
    }

    def fake_train(records, **kwargs):
        captured["records"] = records
        captured["kwargs"] = kwargs
        return artifact

    monkeypatch.setattr(bot, "ENABLE_SHADOW_ML_NN_CHALLENGER", True)
    monkeypatch.setattr(
        bot,
        "load_shadow_ml_training_history",
        lambda path, **kwargs: (
            [{"fixture_id": 1}],
            {"records_scanned": 1, "joined_training_rows": 1},
        ),
    )
    monkeypatch.setattr(
        bot,
        "summarize_shadow_ml_training_data",
        lambda value: {
            "eligible_records": 1,
            "unique_fixtures": 1,
            "span_days": 21.0,
            "training_data_hash": "hash",
        },
    )
    monkeypatch.setattr(bot, "load_shadow_nn_model_cached", lambda force=False: {})
    monkeypatch.setattr(bot, "train_shadow_nn_model", fake_train)
    monkeypatch.setattr(bot, "_shadow_nn_artifact_is_safe", lambda value: True)
    monkeypatch.setattr(bot, "save_shadow_ml_model_file", lambda path, value: None)
    monkeypatch.setattr(bot, "_set_shadow_ml_variant_cache", lambda *args, **kwargs: None)

    result = bot._train_shadow_ml_once_local(
        force=True,
        trigger="test-nn",
        history_path=str(tmp_path / "history.jsonl"),
        output_path=str(tmp_path / "nn-candidate.json"),
        variant="nn",
    )

    assert result["status"] == "trained"
    kwargs = captured["kwargs"]
    assert kwargs["static_predictions_path"] == bot.SHADOW_ML_PREDICTIONS_FILE
    assert kwargs["rolling_predictions_path"] == bot.SHADOW_ML_ROLLING_PREDICTIONS_FILE
    assert kwargs["release_input_records"] is True
    assert kwargs["config"].offline_ready_min_span_days == (
        bot._shadow_nn_offline_ready_min_span_days()
    )
    assert kwargs["config"].offline_ready_min_span_days < (
        bot._shadow_ml_config().offline_ready_min_span_days
    )