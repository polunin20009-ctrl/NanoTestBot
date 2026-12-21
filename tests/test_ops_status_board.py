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
    assert by_id["shadow_ml.nn_policy"]["status"] == "watch"
    assert "политик" in by_id["shadow_ml.nn_policy"]["summary"].lower()
    assert report["overall"] == "fix"
    table = render_ops_status_table(report)
    assert "Discovery profile" not in table
    assert "Поиск точных комбинаций" in table


def test_ops_status_thin_spots_storage_journals_and_allow(tmp_path: Path) -> None:
    now = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)
    data = tmp_path / "data"
    stats = tmp_path / "stats"
    data.mkdir()
    stats.mkdir()

    # Small reconcile index stays ok; oversized market index is watch.
    (data / "observation_history.jsonl.reconcile.sqlite3").write_bytes(b"x" * 100)
    market_index = data / "market_benchmark.jsonl.index.sqlite3"
    market_index.write_bytes(b"0")
    # Avoid allocating multi-GiB in the test: stub size via fake file + monkeypatch
    # is heavier than needed; instead write a marker and assert the missing/empty
    # path. We validate thresholds with a tiny file and a patched size helper below.
    (data / "observation_history.jsonl").write_text("{}\n", encoding="utf-8")
    (data / "decision_snapshots.jsonl").write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "record_type": "decision",
                        "created_at_utc": "2026-12-15T10:00:00+00:00",
                        "decision_key": "1:46:WINDOW_1:ALLOW:v3",
                        "decision": {
                            "final_decision": "ALLOW",
                            "active_publication_allow": True,
                        },
                    }
                ),
                json.dumps(
                    {
                        "record_type": "outcome",
                        "created_at_utc": "2026-12-15T11:00:00+00:00",
                        "decision_key": "1:46:WINDOW_1:ALLOW:v3",
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    (data / "market_benchmark.jsonl").write_text("{}\n", encoding="utf-8")
    (data / "shadow_candidates.jsonl").write_text("{}\n", encoding="utf-8")
    (data / "shadow_ml_nn_predictions.jsonl").write_text("{}\n", encoding="utf-8")
    _write(
        stats / "shadow_ml_nn_model.json",
        {"status": "offline_ready", "production_applied": False, "targets": {}},
    )
    _write(
        stats / "league_2h_stats.json",
        {"updated_at_utc": "2026-12-15T11:00:00+00:00"},
    )
    # Create enough archives to trip the watch threshold (>=120).
    for idx in range(125):
        (data / f"observation_history.2026-01-01.{idx:03d}.jsonl.gz").write_bytes(
            b"gz"
        )

    import ops_status.board as board

    real_path_size = board._path_size

    def fake_path_size(path: Path) -> int:
        name = path.name
        if name.endswith("market_benchmark.jsonl.index.sqlite3"):
            return 5 * 1024 ** 3
        if name.endswith("observation_history.jsonl.reconcile.sqlite3"):
            return 9 * 1024 ** 3
        return real_path_size(path)

    board._path_size = fake_path_size  # type: ignore[assignment]
    try:
        report = evaluate_ops_status(tmp_path, now=now)
    finally:
        board._path_size = real_path_size  # type: ignore[assignment]

    by_id = {row["id"]: row for row in report["rows"]}
    assert report["schema_version"] == "ops_status_v2"
    assert by_id["storage.reconcile_index"]["status"] == "fix"
    assert "раздулся" in by_id["storage.reconcile_index"]["summary"]
    assert by_id["storage.market_benchmark_index"]["status"] == "watch"
    assert by_id["storage.observation_archives"]["status"] == "watch"
    assert by_id["publication.last_allow"]["status"] == "ok"
    assert "ALLOW" in by_id["publication.last_allow"]["summary"]
    assert by_id["journals.decision_snapshots"]["status"] == "ok"
    assert by_id["journals.market_benchmark"]["status"] == "ok"
    assert by_id["shadow_ml.nn_predictions"]["status"] == "ok"
    assert by_id["factors.league_2h_stats"]["status"] == "ok"
    table = render_ops_status_table(report)
    assert "Индекс сверки наблюдений" in table
    assert "Архивы журнала наблюдений" in table


def test_ops_status_bounded_pool_rejection_stays_ok(tmp_path: Path) -> None:
    now = datetime(2026, 12, 21, 20, 0, tzinfo=timezone.utc)
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "observation_history.jsonl").write_text("{}\n", encoding="utf-8")
    _write(
        tmp_path / "stats" / "research_health.json",
        {
            "overall": "critical",
            "evaluated_at": "2026-12-21T19:30:00Z",
            "counts": {"critical": 1, "warning": 0, "ok": 1, "skipped": 0},
            "checks": [
                {
                    "id": "pools.exact_four_shadow",
                    "level": "critical",
                    "message": "Candidate-pool capacity rejected many discovered candidates.",
                    "metrics": {
                        "occupied": 29,
                        "capacity": 32,
                        "effective_capacity": 32,
                        "capacity_state": "available",
                        "not_admitted": 6,
                        "purge_transition_portfolio_deferred": False,
                    },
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
    report = evaluate_ops_status(tmp_path, now=now)
    by_id = {row["id"]: row for row in report["rows"]}
    assert by_id["research.health"]["status"] == "ok"
    assert by_id["research.pools.exact_four_shadow"]["status"] == "ok"
    assert "в порядке" in by_id["research.pools.exact_four_shadow"]["summary"]

    _write(
        tmp_path / "stats" / "research_health.json",
        {
            "overall": "critical",
            "evaluated_at": "2026-12-21T19:30:00Z",
            "counts": {"critical": 1, "warning": 0, "ok": 0, "skipped": 0},
            "checks": [
                {
                    "id": "pools.exact_four_shadow",
                    "level": "critical",
                    "message": "Candidate-pool counters are invalid.",
                    "metrics": {
                        "occupied": 33,
                        "capacity": 32,
                        "effective_capacity": 32,
                        "capacity_state": "over_capacity",
                        "not_admitted": 0,
                    },
                }
            ],
        },
    )
    broken = evaluate_ops_status(tmp_path, now=now)
    broken_by_id = {row["id"]: row for row in broken["rows"]}
    assert broken_by_id["research.health"]["status"] == "fix"
    assert broken_by_id["research.pools.exact_four_shadow"]["status"] == "fix"


def test_ops_status_long_running_discovery_becomes_watch(tmp_path: Path) -> None:
    now = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "observation_history.jsonl").write_text("{}\n", encoding="utf-8")
    _write(
        tmp_path / "stats" / "research_health.json",
        {
            "overall": "ok",
            "evaluated_at": "2026-12-15T11:30:00Z",
            "counts": {"critical": 0, "warning": 0, "ok": 1, "skipped": 0},
            "checks": [
                {
                    "id": "discovery.precision_shadow",
                    "level": "ok",
                    "message": "Discovery is running.",
                    "metrics": {"running_since": "2026-12-15T08:30:00Z"},
                }
            ],
        },
    )
    report = evaluate_ops_status(tmp_path, now=now)
    by_id = {row["id"]: row for row in report["rows"]}
    row = by_id["research.discovery.precision_shadow"]
    assert row["status"] == "watch"
    assert "идёт уже" in row["summary"]
    assert "Discovery is running" not in row["summary"]
