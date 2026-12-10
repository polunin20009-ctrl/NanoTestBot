from __future__ import annotations

from datetime import datetime, timedelta, timezone

from wide_research.prob_threshold_calibration import (
    ProbThresholdCalibrationPolicy,
    apply_bot_drought_relief,
    apply_dual_prob_threshold_gates,
    apply_publication_prob_gate,
    calibrate_dual_publication_floors,
    calibrate_publication_min_prob,
    calibration_inputs_from_feature_values,
    calibration_summary_row,
    extract_bot_prob_to90,
    extract_rolling_ml_prob_to90,
    hit_rate_lcb,
    iter_threshold_grid,
    rolling_ml_prob_from_prediction,
    slim_dual_calibration_for_cache,
)


def _samples_at(prob: float, wins: int, losses: int) -> list[tuple[float, bool]]:
    return [(prob, True)] * wins + [(prob, False)] * losses


def test_hit_rate_lcb_penalizes_small_samples() -> None:
    dense = hit_rate_lcb(118, 130)
    sparse = hit_rate_lcb(37, 40)
    assert dense > sparse


def test_calibrator_prefers_stable_high_hit_rate_over_tiny_perfect_pocket() -> None:
    # Dense 91% at >=81 should beat sparse 100% at >=86 under LCB.
    samples = (
        _samples_at(80.0, wins=80, losses=20)
        + _samples_at(81.0, wins=90, losses=10)
        + _samples_at(86.0, wins=8, losses=0)
    )
    policy = ProbThresholdCalibrationPolicy(
        min_resolved=40,
        min_threshold=80.0,
        max_threshold=88.0,
        grid_step=1.0,
        hysteresis_lcb_eps=0.0,
    )
    result = calibrate_publication_min_prob(samples, policy=policy)
    assert result["active"] is True
    assert result["selected_threshold"] == 81.0
    assert result["selected"]["resolved"] == 108
    assert result["selected"]["hit_rate"] == 98 / 108


def test_calibrator_stays_inactive_when_no_threshold_beats_baseline() -> None:
    samples = _samples_at(82.0, wins=90, losses=10)
    policy = ProbThresholdCalibrationPolicy(
        min_resolved=40,
        min_threshold=80.0,
        max_threshold=88.0,
        grid_step=1.0,
        require_improvement_vs_baseline=True,
        hysteresis_lcb_eps=0.0,
    )
    result = calibrate_publication_min_prob(samples, policy=policy)
    # Raising the floor only shrinks N while keeping the same hit rate, so the
    # baseline LCB remains best and no extra gate is armed.
    assert result["active"] is False
    assert result["selected_threshold"] is None
    assert result["selection_reason"] == "no_threshold_beats_baseline_lcb"


def test_calibrator_hysteresis_keeps_previous_threshold() -> None:
    samples = (
        _samples_at(80.0, wins=40, losses=20)
        + _samples_at(81.0, wins=80, losses=10)
        + _samples_at(82.0, wins=80, losses=8)
    )
    policy = ProbThresholdCalibrationPolicy(
        min_resolved=40,
        min_threshold=80.0,
        max_threshold=85.0,
        grid_step=1.0,
        # Large enough that a nearby previous floor is retained.
        hysteresis_lcb_eps=0.20,
        require_improvement_vs_baseline=False,
    )
    fresh = calibrate_publication_min_prob(samples, policy=policy)
    assert fresh["active"] is True
    assert fresh["selected_threshold"] in {81.0, 82.0}
    previous = 81.0 if fresh["selected_threshold"] == 82.0 else 82.0
    kept = calibrate_publication_min_prob(
        samples,
        policy=policy,
        previous_threshold=previous,
    )
    assert kept["selected_threshold"] == previous
    assert kept["selection_reason"] == "hysteresis_keep_previous"


def test_grid_includes_bounds() -> None:
    policy = ProbThresholdCalibrationPolicy(
        min_threshold=80.0,
        max_threshold=81.5,
        grid_step=0.5,
    )
    assert iter_threshold_grid(policy) == (80.0, 80.5, 81.0, 81.5)


def test_extract_and_persist_calibration_inputs() -> None:
    values = {
        "bot.prob_to90": 84.25,
        "bot.baseline_prob_to90": 70.0,
        "bot.prob_next_15": 41.0,
        "ml.rolling.prob_to90": 86.5,
        "ml.rolling.prob_next_15": 44.25,
    }
    payload = {"calibration_inputs": calibration_inputs_from_feature_values(values)}
    assert extract_bot_prob_to90(payload) == 84.25
    assert extract_rolling_ml_prob_to90(payload) == 86.5
    assert payload["calibration_inputs"]["ml.rolling.prob_next_15"] == 44.25
    assert extract_bot_prob_to90(
        {"source_input": {"matched_values": {"bot.prob_to90": 79.5}}}
    ) == 79.5


def test_normalize_and_enrich_missing_ml_to90_from_prediction() -> None:
    from wide_research.prob_threshold_calibration import (
        enrich_calibration_inputs_from_rolling_prediction,
        normalize_trigger_calibration_inputs,
    )

    old = {
        "nomination_evidence": True,
        "source_input": {
            "matched_values": {
                "bot.prob_to90": 86.7,
                "ml.rolling.prob_next_15": 47.2,
            }
        },
    }
    normalized = normalize_trigger_calibration_inputs(old)
    assert normalized["calibration_inputs"]["bot.prob_to90"] == 86.7
    assert normalized["calibration_inputs"]["ml.rolling.prob_next_15"] == 47.2
    assert "ml.rolling.prob_to90" not in normalized["calibration_inputs"]

    enriched = enrich_calibration_inputs_from_rolling_prediction(
        normalized,
        {
            "record_type": "shadow_ml_rolling_prediction",
            "predictions": {
                "to90": {
                    "status": "ok",
                    "calibrated_probability_pct": 86.7,
                    "production_applied": False,
                },
                "next15": {
                    "status": "ok",
                    "calibrated_probability_pct": 47.2,
                    "production_applied": False,
                },
            },
        },
    )
    assert extract_rolling_ml_prob_to90(enriched) == 86.7
    assert enriched["calibration_inputs"]["ml.rolling.prob_next_15"] == 47.2


def test_rolling_ml_prob_from_prediction_record() -> None:
    assert (
        rolling_ml_prob_from_prediction(
            {
                "predictions": {
                    "to90": {
                        "status": "ok",
                        "calibrated_probability_pct": 83.25,
                        "production_applied": False,
                    }
                }
            }
        )
        == 83.25
    )
    assert (
        rolling_ml_prob_from_prediction(
            {
                "predictions": {
                    "to90": {
                        "status": "ok",
                        "calibrated_probability_pct": 83.25,
                        "production_applied": True,
                    }
                }
            }
        )
        is None
    )


def test_dual_tracks_publish_bot_and_shadow_rolling_ml() -> None:
    samples = []
    for idx in range(60):
        samples.append(
            {
                "calibration_inputs": {
                    "bot.prob_to90": 80.0 + (idx % 5),
                    "ml.rolling.prob_to90": 82.0 + (idx % 5),
                },
                "outcome_status": "win" if idx % 10 else "loss",
            }
        )
    # Dense high-quality rolling-ML pocket above 85.
    for _ in range(50):
        samples.append(
            {
                "calibration_inputs": {
                    "bot.prob_to90": 81.0,
                    "ml.rolling.prob_to90": 86.0,
                },
                "outcome_status": "win",
            }
        )
    policy = ProbThresholdCalibrationPolicy(
        min_resolved=40,
        min_threshold=80.0,
        max_threshold=88.0,
        grid_step=1.0,
        hysteresis_lcb_eps=0.0,
        require_improvement_vs_baseline=False,
    )
    dual = calibrate_dual_publication_floors(samples, policy=policy)
    assert dual["publication_track"] == "bot"
    assert "bot" in dual["tracks"]
    assert "rolling_ml" in dual["tracks"]
    assert dual["selected_threshold"] == dual["tracks"]["bot"]["selected_threshold"]
    assert dual["shadow_comparison"]["comparable_resolved"] > 0

    gate = apply_dual_prob_threshold_gates(
        combination_allow=True,
        bot_prob_to90=81.0,
        rolling_ml_prob_to90=86.0,
        calibration=dual,
    )
    assert gate["publication_track"] == "bot"
    assert "publication" in gate
    assert "rolling_ml" in gate["shadow"]
    assert gate["allow"] == gate["publication"]["allow"]


def test_publication_gate_and_fail_closed_without_prob() -> None:
    calibration = {
        "active": True,
        "selected_threshold": 81.5,
    }
    blocked = apply_publication_prob_gate(
        combination_allow=True,
        bot_prob_to90=81.0,
        calibration=calibration,
    )
    assert blocked["allow"] is False
    assert blocked["reason"] == "prob_below_calibrated_threshold"

    missing = apply_publication_prob_gate(
        combination_allow=True,
        bot_prob_to90=None,
        calibration=calibration,
    )
    assert missing["allow"] is False
    assert missing["reason"] == "bot_prob_unavailable_for_calibrated_gate"

    allowed = apply_publication_prob_gate(
        combination_allow=True,
        bot_prob_to90=81.5,
        calibration=calibration,
    )
    assert allowed["allow"] is True
    assert allowed["reason"] == "combination_and_calibrated_prob"


def test_slim_cache_keeps_selected_floor_and_drops_grid() -> None:
    samples = (
        _samples_at(80.0, wins=40, losses=20)
        + _samples_at(82.0, wins=80, losses=8)
    )
    policy = ProbThresholdCalibrationPolicy(
        min_resolved=40,
        min_threshold=80.0,
        max_threshold=85.0,
        grid_step=1.0,
        hysteresis_lcb_eps=0.0,
        require_improvement_vs_baseline=False,
    )
    dual = calibrate_dual_publication_floors(
        [
            {
                "calibration_inputs": {
                    "bot.prob_to90": prob,
                    "ml.rolling.prob_to90": prob,
                },
                "outcome_status": "win" if won else "loss",
            }
            for prob, won in samples
        ],
        policy=policy,
        rule_id="rule-a",
        phase_id="phase-a",
    )
    assert dual["tracks"]["bot"]["grid"]
    slim = slim_dual_calibration_for_cache(dual)
    assert "grid" not in slim["tracks"]["bot"]
    assert slim["tracks"]["bot"]["selected_threshold"] == dual["tracks"]["bot"][
        "selected_threshold"
    ]
    assert slim["rule_id"] == "rule-a"
    row = calibration_summary_row(dual)
    assert row["rule_id"] == "rule-a"
    assert row["tracks"]["bot"]["sample_count_with_prob"] == dual[
        "sample_count_with_prob"
    ]
    assert "grid" not in row["tracks"]["bot"]


def _timed_sample(
    *,
    bot_prob: float,
    ml_prob: float,
    won: bool,
    triggered_at: datetime,
) -> dict:
    return {
        "calibration_inputs": {
            "bot.prob_to90": bot_prob,
            "ml.rolling.prob_to90": ml_prob,
        },
        "outcome_status": "win" if won else "loss",
        "triggered_at_utc": triggered_at.isoformat().replace("+00:00", "Z"),
    }


def test_drought_relief_steps_down_live_bot_floor_for_telegram() -> None:
    """When recent volume at the LCB floor is starved, ease bot for Telegram."""

    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    # Historical dense pocket that LCB+hysteresis locks at 83.0.
    historical: list[dict] = []
    for _ in range(50):
        historical.append(
            _timed_sample(
                bot_prob=80.0,
                ml_prob=80.0,
                won=False,
                triggered_at=now - timedelta(days=20),
            )
        )
    for _ in range(100):
        historical.append(
            _timed_sample(
                bot_prob=83.0,
                ml_prob=84.0,
                won=True,
                triggered_at=now - timedelta(days=15),
            )
        )
    for _ in range(10):
        historical.append(
            _timed_sample(
                bot_prob=83.0,
                ml_prob=84.0,
                won=False,
                triggered_at=now - timedelta(days=14),
            )
        )
    # Recent window: combination fires exist around 82.0–82.5, none at >=83.
    recent: list[dict] = []
    for idx in range(6):
        recent.append(
            _timed_sample(
                bot_prob=82.5,
                ml_prob=82.5,
                won=True,
                triggered_at=now - timedelta(hours=6 + idx),
            )
        )
    samples = historical + recent
    policy = ProbThresholdCalibrationPolicy(
        min_resolved=40,
        min_threshold=80.0,
        max_threshold=86.0,
        grid_step=0.5,
        # Sticky champion floor (as in production) until drought eases it.
        hysteresis_lcb_eps=0.20,
        require_improvement_vs_baseline=False,
        drought_relief_enabled=True,
        drought_window_days=3.0,
        drought_min_signals=3,
        drought_min_combo_matches=3,
        drought_max_step_down=1.0,
        drought_max_lcb_drop=0.05,
    )
    dual = calibrate_dual_publication_floors(
        samples,
        policy=policy,
        previous={
            "active": True,
            "selected_threshold": 83.0,
            "lcb_selected_threshold": 83.0,
            "tracks": {
                "bot": {
                    "active": True,
                    "selected_threshold": 83.0,
                    "lcb_selected_threshold": 83.0,
                    "publish_floor": 83.0,
                },
                "rolling_ml": {"active": True, "selected_threshold": 84.0},
            },
        },
        calibrated_at_utc=now.isoformat().replace("+00:00", "Z"),
        now=now,
        volume_samples=samples,
    )
    assert dual["tracks"]["bot"]["drought_relief"]["applied"] is True
    assert dual["tracks"]["bot"]["drought_relief"]["version"] == "drought_v2_conditional"
    assert dual["tracks"]["bot"]["drought_relief"]["combo_match_count"] == 6
    assert dual["selection_reason"] == "drought_relief_step_down"
    # One step within max_step_down; prefer least aggressive restore.
    assert dual["selected_threshold"] == 82.5
    assert dual["publish_floor"] == 82.5
    assert dual["drought_relief"]["lcb_selected_threshold"] == 83.0
    assert dual["lcb_selected_threshold"] == 83.0
    # Shadow ML track is untouched by drought relief.
    assert dual["tracks"]["rolling_ml"].get("drought_relief") is None
    assert dual["tracks"]["rolling_ml"]["selection_reason"] != "drought_relief_step_down"

    # Telegram gate uses the relieved bot floor immediately.
    blocked_before = apply_publication_prob_gate(
        combination_allow=True,
        bot_prob_to90=82.5,
        calibration={
            "active": True,
            "selected_threshold": 83.0,
        },
    )
    assert blocked_before["allow"] is False
    allowed_after = apply_dual_prob_threshold_gates(
        combination_allow=True,
        bot_prob_to90=82.5,
        rolling_ml_prob_to90=82.5,
        calibration=dual,
    )
    assert allowed_after["allow"] is True
    assert allowed_after["selected_threshold"] == 82.5


def test_drought_relief_skipped_without_timestamps() -> None:
    samples = (
        _samples_at(80.0, wins=40, losses=20)
        + _samples_at(83.0, wins=90, losses=8)
    )
    policy = ProbThresholdCalibrationPolicy(
        min_resolved=40,
        min_threshold=80.0,
        max_threshold=86.0,
        grid_step=1.0,
        hysteresis_lcb_eps=0.0,
        require_improvement_vs_baseline=False,
        drought_relief_enabled=True,
        drought_min_signals=3,
    )
    dual = calibrate_dual_publication_floors(
        [
            {
                "calibration_inputs": {
                    "bot.prob_to90": prob,
                    "ml.rolling.prob_to90": prob,
                },
                "outcome_status": "win" if won else "loss",
            }
            for prob, won in samples
        ],
        policy=policy,
    )
    assert dual["drought_relief"]["applied"] is False
    assert dual["drought_relief"]["reason"] == "no_timed_volume_events"


def test_drought_relief_respects_lcb_drop_guard() -> None:
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    samples: list[dict] = []
    # Strong high floor.
    for _ in range(80):
        samples.append(
            _timed_sample(
                bot_prob=84.0,
                ml_prob=84.0,
                won=True,
                triggered_at=now - timedelta(days=10),
            )
        )
    for _ in range(5):
        samples.append(
            _timed_sample(
                bot_prob=84.0,
                ml_prob=84.0,
                won=False,
                triggered_at=now - timedelta(days=9),
            )
        )
    # Weaker lower band would crush LCB if eased.
    for _ in range(40):
        samples.append(
            _timed_sample(
                bot_prob=83.0,
                ml_prob=83.0,
                won=False,
                triggered_at=now - timedelta(days=8),
            )
        )
    for _ in range(40):
        samples.append(
            _timed_sample(
                bot_prob=83.0,
                ml_prob=83.0,
                won=True,
                triggered_at=now - timedelta(days=8),
            )
        )
    # Recent combo matches below 84, enough to blame the floor.
    for idx in range(6):
        samples.append(
            _timed_sample(
                bot_prob=83.0,
                ml_prob=83.0,
                won=True,
                triggered_at=now - timedelta(hours=2 + idx),
            )
        )
    policy = ProbThresholdCalibrationPolicy(
        min_resolved=40,
        min_threshold=82.0,
        max_threshold=86.0,
        grid_step=1.0,
        hysteresis_lcb_eps=0.0,
        require_improvement_vs_baseline=False,
        drought_relief_enabled=True,
        drought_window_days=3.0,
        drought_min_signals=3,
        drought_min_combo_matches=3,
        drought_max_step_down=1.0,
        drought_max_lcb_drop=0.01,
    )
    dual = calibrate_dual_publication_floors(
        samples,
        policy=policy,
        previous={
            "tracks": {
                "bot": {
                    "active": True,
                    "selected_threshold": 84.0,
                    "lcb_selected_threshold": 84.0,
                    "publish_floor": 84.0,
                },
            }
        },
        now=now,
        volume_samples=samples,
    )
    assert dual["tracks"]["bot"]["drought_relief"]["applied"] is False
    assert dual["tracks"]["bot"]["drought_relief"]["reason"] == "no_safe_lcb_step"


def test_drought_v2_skips_when_combination_itself_is_scarce() -> None:
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    samples: list[dict] = []
    for _ in range(80):
        samples.append(
            _timed_sample(
                bot_prob=84.0,
                ml_prob=84.0,
                won=True,
                triggered_at=now - timedelta(days=10),
            )
        )
    for _ in range(10):
        samples.append(
            _timed_sample(
                bot_prob=84.0,
                ml_prob=84.0,
                won=False,
                triggered_at=now - timedelta(days=9),
            )
        )
    # Only two recent combo matches — not enough to blame the floor.
    for idx in range(2):
        samples.append(
            _timed_sample(
                bot_prob=82.5,
                ml_prob=82.5,
                won=True,
                triggered_at=now - timedelta(hours=3 + idx),
            )
        )
    policy = ProbThresholdCalibrationPolicy(
        min_resolved=40,
        min_threshold=80.0,
        max_threshold=86.0,
        grid_step=0.5,
        hysteresis_lcb_eps=0.20,
        require_improvement_vs_baseline=False,
        drought_min_signals=5,
        drought_min_combo_matches=5,
        drought_max_step_down=1.0,
    )
    dual = calibrate_dual_publication_floors(
        samples,
        policy=policy,
        previous={
            "tracks": {
                "bot": {
                    "active": True,
                    "selected_threshold": 84.0,
                    "lcb_selected_threshold": 84.0,
                    "publish_floor": 84.0,
                }
            }
        },
        now=now,
        volume_samples=samples,
    )
    assert dual["drought_relief"]["applied"] is False
    assert dual["drought_relief"]["reason"] == "combo_scarce_not_floor_starvation"
    assert dual["drought_relief"]["combo_match_count"] == 2
    assert dual["selected_threshold"] == dual["lcb_selected_threshold"]


def test_drought_v2_recovers_publish_floor_toward_lcb() -> None:
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    samples: list[dict] = []
    for _ in range(90):
        samples.append(
            _timed_sample(
                bot_prob=84.0,
                ml_prob=84.0,
                won=True,
                triggered_at=now - timedelta(days=12),
            )
        )
    for _ in range(10):
        samples.append(
            _timed_sample(
                bot_prob=84.0,
                ml_prob=84.0,
                won=False,
                triggered_at=now - timedelta(days=11),
            )
        )
    # Plenty of recent passes even at 84.
    for idx in range(10):
        samples.append(
            _timed_sample(
                bot_prob=84.0,
                ml_prob=84.0,
                won=True,
                triggered_at=now - timedelta(hours=1 + idx),
            )
        )
    policy = ProbThresholdCalibrationPolicy(
        min_resolved=40,
        min_threshold=80.0,
        max_threshold=86.0,
        grid_step=0.5,
        hysteresis_lcb_eps=0.20,
        require_improvement_vs_baseline=False,
        drought_min_signals=5,
        drought_min_combo_matches=5,
        drought_recover_signals=8,
        drought_recover_ok_cycles=2,
        drought_max_step_up=0.5,
    )
    dual = calibrate_dual_publication_floors(
        samples,
        policy=policy,
        previous={
            "tracks": {
                "bot": {
                    "active": True,
                    "selected_threshold": 83.5,
                    "lcb_selected_threshold": 84.0,
                    "publish_floor": 83.5,
                    "drought_relief": {
                        "reason": "volume_ok",
                        "recover_ok_streak": 1,
                    },
                }
            }
        },
        now=now,
        volume_samples=samples,
    )
    assert dual["lcb_selected_threshold"] == 84.0
    assert dual["selection_reason"] == "drought_recover_step_up"
    assert dual["selected_threshold"] == 84.0
    assert dual["drought_relief"]["applied"] is True


def test_apply_bot_drought_relief_disabled() -> None:
    track = {
        "active": True,
        "selected_threshold": 83.0,
        "selected": {"threshold": 83.0, "lcb": 0.8, "eligible": True},
        "prob_feature": "bot.prob_to90",
    }
    policy = ProbThresholdCalibrationPolicy(drought_relief_enabled=False)
    out = apply_bot_drought_relief(track, samples=[], policy=policy)
    assert out["drought_relief"]["reason"] == "disabled"
    assert out["selected_threshold"] == 83.0
