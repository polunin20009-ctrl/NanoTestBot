from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from ops_status import evaluate_ops_status, render_ops_status_table


def _write(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_ops_status_marks_missing_champion_and_healthy_disk(tmp_path: Path) -> None:
    now = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)
    (tmp_path / "stats").mkdir()
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "observation_history.jsonl").write_text("{}\n", encoding="utf-8")

    report = evaluate_ops_status(
        tmp_path,
        now=now,
        runtime={
            "memory": {"available_mb": 5000, "swap_used_mb": 100},
            "service": {"unit": "goalbot-test.service", "active": "active"},
        },
    )

    by_id = {row["id"]: row for row in report["rows"]}
    assert by_id["champion.active"]["status"] == "fix"
    assert by_id["champion.active"]["title"] == "Чемпион публикации"
    assert by_id["runtime.service"]["status"] == "ok"
    assert by_id["resources.memory"]["status"] == "ok"
    assert by_id["resources.disk"]["status"] in {"ok", "watch"}
    table = render_ops_status_table(report)
    assert "ЧИНИТЬ" in table
    assert "Чемпион публикации" in table


def test_ops_status_champion_and_nn_collecting(tmp_path: Path) -> None:
    now = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)
    _write(
        tmp_path / "stats" / "automatic_publication_champion.json",
        {
            "status": "ok",
            "active_rule_id": "rule-a",
            "recommended_rule_id": None,
            "switched": False,
            "active_degraded": False,
            "publication_suspended": False,
            "production_enabled": True,
            "active_tenure_days": 11.5,
            "generated_at_utc": "2026-12-15T11:00:00+00:00",
            "duel_mode": "standard",
            "evaluations": {
                "rule-a": {
                    "metrics": {
                        "hit_rate": 0.81,
                        "resolved": 100,
                        "wins": 81,
                        "losses": 19,
                        "posterior": {"lower": 0.77, "mean": 0.81},
                        "triggers_per_week": 90,
                        "degraded": False,
                    }
                }
            },
            "prob_threshold_calibration": {
                "publish_floor": 85.5,
                "selected_threshold": 85.5,
                "selected": {"lcb": 0.84, "hit_rate": 0.9},
                "drought_relief": {
                    "applied": False,
                    "reason": "volume_ok",
                    "combo_match_count": 50,
                    "recent_pass_count": 20,
                },
            },
        },
    )
    _write(
        tmp_path / "stats" / "research_health.json",
        {
            "overall": "critical",
            "evaluated_at": "2026-12-15T11:30:00Z",
            "counts": {"critical": 1, "warning": 0, "ok": 3, "skipped": 0},
            "checks": [
                {
                    "id": "discovery.precision_shadow",
                    "level": "critical",
                    "message": "Discovery profile has repeated failures.",
                    "metrics": {"failures": 3},
                },
                {
                    "id": "runtime.live_feed",
                    "level": "ok",
                    "message": "Live fixture feed heartbeat.",
                    "metrics": {"age_seconds": 12},
                },
            ],
        },
    )
    _write(
        tmp_path / "stats" / "shadow_ml_nn_model.json",
        {
            "status": "collecting",
            "production_applied": False,
            "model_id": "shadow_ml_nn:test",
            "created_at_utc": "2026-12-14T05:17:14+00:00",
            "targets": {
                "next15": {
                    "trained": True,
                    "status": "collecting",
                    "readiness_reasons": ["offline_min_span_days"],
                },
                "to90": {
                    "trained": True,
                    "status": "collecting",
                    "readiness_reasons": ["offline_min_span_days"],
                },
                "publish": {
                    "trained": True,
                    "status": "collecting",
                    "readiness_reasons": ["offline_min_span_days"],
                },
            },
        },
    )
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "observation_history.jsonl").write_text("{}\n", encoding="utf-8")

    report = evaluate_ops_status(tmp_path, now=now)
    by_id = {row["id"]: row for row in report["rows"]}

    assert by_id["champion.active"]["status"] == "ok"
    assert "стабилен" in by_id["champion.active"]["summary"]
    assert by_id["champion.lcb_drought"]["status"] == "ok"
    assert "порог публикации" in by_id["champion.lcb_drought"]["summary"]
    assert by_id["research.health"]["status"] == "fix"
    assert "критичн" in by_id["research.health"]["summary"]
    assert by_id["research.discovery.precision_shadow"]["status"] == "fix"
    assert "падает" in by_id["research.discovery.precision_shadow"]["summary"]
    assert by_id["research.discovery.precision_shadow"]["title"] == (
        "Поиск точных комбинаций"
    )
    assert by_id["shadow_ml.nn"]["status"] == "watch"
    assert "мало дней истории" in by_id["shadow_ml.nn"]["summary"]
    assert "offline_min_span_days" in str(
        by_id["shadow_ml.nn"]["metrics"].get("readiness_reasons")
    )
    assert report["overall"] == "fix"
    table = render_ops_status_table(report)
    assert "Discovery profile" not in table
    assert "Поиск точных комбинаций" in table
