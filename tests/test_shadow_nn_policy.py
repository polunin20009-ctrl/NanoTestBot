from __future__ import annotations

import json
from pathlib import Path

from shadow_ml.nn_policy import (
    POLICY_ALGORITHM_VERSION,
    POLICY_ARTIFACT_TYPE,
    POLICY_MODES,
    ShadowNNPolicyConfig,
    build_policy_decision_record,
    decide_shadow_nn_policy,
    evaluate_threshold,
    fit_balance_mode,
    fit_max_hit_mode,
    fit_shadow_nn_policy,
)
from shadow_ml.storage import append_prediction_record, iter_prediction_records


def _examples_split() -> list[tuple[float, bool]]:
    # Low scores mostly miss; high scores mostly hit.
    rows: list[tuple[float, bool]] = []
    for score in range(55, 70):
        rows.extend((float(score), False) for _ in range(3))
        rows.append((float(score), True))
    for score in range(70, 85):
        rows.extend((float(score), True) for _ in range(4))
        rows.append((float(score), False))
    for score in range(85, 93):
        rows.extend((float(score), True) for _ in range(8))
        rows.append((float(score), False))
    return rows


def test_max_hit_prefers_high_threshold_with_strong_hit_rate() -> None:
    examples = _examples_split()
    config = ShadowNNPolicyConfig(min_accepted=20, min_fit_examples=40)
    mode = fit_max_hit_mode(examples, config)
    assert mode is not None
    assert mode["mode"] == "max_hit"
    assert mode["threshold_pct"] >= 80.0
    assert mode["hit_rate"] >= 0.8


def test_balance_accepts_more_than_max_hit() -> None:
    examples = _examples_split()
    config = ShadowNNPolicyConfig(
        min_accepted=20,
        min_fit_examples=40,
        balance_hit_weight=0.55,
    )
    max_hit = fit_max_hit_mode(examples, config)
    balance = fit_balance_mode(examples, config)
    assert max_hit is not None and balance is not None
    assert balance["coverage"] >= max_hit["coverage"]
    # Balance trades some hit-rate for coverage versus pure max-hit.
    assert balance["hit_rate"] <= max_hit["hit_rate"] + 1e-9
    assert balance["threshold_pct"] <= max_hit["threshold_pct"] + 1e-9


def test_fit_artifact_and_decisions_are_shadow_only() -> None:
    examples = _examples_split()
    artifact = fit_shadow_nn_policy(
        examples,
        config=ShadowNNPolicyConfig(min_accepted=20, min_fit_examples=40),
        now="2026-03-01T00:00:00+00:00",
    )
    assert artifact["artifact_type"] == POLICY_ARTIFACT_TYPE
    assert artifact["algorithm_version"] == POLICY_ALGORITHM_VERSION
    assert artifact["production_applied"] is False
    assert artifact["shadow_only"] is True
    assert artifact["status"] == "offline_ready"
    for mode_name in POLICY_MODES:
        assert artifact["modes"][mode_name] is not None

    decision = decide_shadow_nn_policy(artifact, 99.0)
    assert decision["production_applied"] is False
    assert decision["status"] == "ok"
    assert decision["modes"]["max_hit"]["recommend"] is True
    assert decision["modes"]["balance"]["recommend"] is True

    low = decide_shadow_nn_policy(artifact, 10.0)
    assert low["modes"]["max_hit"]["recommend"] is False
    assert low["modes"]["balance"]["recommend"] is False


def test_policy_journal_record_roundtrip(tmp_path: Path) -> None:
    examples = _examples_split()
    artifact = fit_shadow_nn_policy(
        examples,
        config=ShadowNNPolicyConfig(min_accepted=20, min_fit_examples=40),
        now="2026-03-01T00:00:00+00:00",
    )
    decision = decide_shadow_nn_policy(artifact, 82.5)
    record = build_policy_decision_record(
        observation_id="fix:1",
        fixture_id=1,
        minute=50,
        score_pct=82.5,
        decision=decision,
        nn_model_id="shadow_ml_nn:test",
        created_at_utc="2026-03-01T00:00:00+00:00",
    )
    path = tmp_path / "shadow_nn_policy_journal.jsonl"
    assert append_prediction_record(path, record) is True
    assert append_prediction_record(path, record) is False  # dedupe
    rows = list(iter_prediction_records(path))
    assert len(rows) == 1
    assert rows[0]["record_type"] == "shadow_nn_policy_decision"
    assert rows[0]["production_applied"] is False
    json.dumps(rows[0], allow_nan=False)


def test_evaluate_threshold_empty_accepts() -> None:
    assert evaluate_threshold([(40.0, True)], 50.0) is None
    metrics = evaluate_threshold([(60.0, True), (70.0, False)], 60.0)
    assert metrics is not None
    assert metrics["accepted"] == 2
    assert metrics["hits"] == 1
    assert metrics["hit_rate"] == 0.5
