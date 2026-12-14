"""Aggregate a human-facing ops status board from existing reports.

This module is intentionally read-only: it never opens research SQLite DBs for
writes, never touches Telegram, and never promotes models.  It only reads JSON
reports / artifacts under the project root and turns them into ok/watch/fix
rows so operators (or the agent) can scan the whole stack at a glance.
"""

from __future__ import annotations

import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, MutableMapping, Optional, Sequence


OPS_STATUS_SCHEMA_VERSION = "ops_status_v1"

_STATUS_RANK = {"ok": 0, "watch": 1, "fix": 2, "skipped": 0}
_STATUS_LABEL = {
    "ok": "OK",
    "watch": "WATCH",
    "fix": "FIX",
    "skipped": "SKIP",
}


def _utc_now(value: Any = None) -> datetime:
    if value is None:
        return datetime.now(timezone.utc)
    if isinstance(value, datetime):
        parsed = value
    else:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("timestamps must be timezone-aware")
    return parsed.astimezone(timezone.utc)


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _read_json(path: Path) -> Optional[Dict[str, Any]]:
    try:
        if not path.is_file():
            return None
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return None
    return payload if isinstance(payload, dict) else None


def _age_seconds(now: datetime, value: Any) -> Optional[float]:
    if value in (None, ""):
        return None
    try:
        stamp = _utc_now(value)
    except ValueError:
        return None
    return max(0.0, (now - stamp).total_seconds())


def _row(
    *,
    row_id: str,
    group: str,
    title: str,
    status: str,
    summary: str,
    metrics: Optional[Mapping[str, Any]] = None,
    source: Optional[str] = None,
) -> Dict[str, Any]:
    if status not in _STATUS_RANK:
        raise ValueError(f"unknown status: {status}")
    return {
        "id": row_id,
        "group": group,
        "title": title,
        "status": status,
        "summary": summary,
        "metrics": dict(metrics or {}),
        "source": source,
    }


def _file_age_row(
    *,
    row_id: str,
    group: str,
    title: str,
    path: Path,
    now: datetime,
    missing_status: str = "fix",
    stale_watch_seconds: float,
    stale_fix_seconds: float,
    present_ok_summary: str,
) -> Dict[str, Any]:
    if not path.is_file():
        return _row(
            row_id=row_id,
            group=group,
            title=title,
            status=missing_status,
            summary="файл отсутствует",
            metrics={"path": str(path)},
            source=str(path),
        )
    age = max(0.0, now.timestamp() - path.stat().st_mtime)
    status = "ok"
    summary = present_ok_summary
    if age >= stale_fix_seconds:
        status = "fix"
        summary = f"слишком старый ({int(age // 3600)}ч)"
    elif age >= stale_watch_seconds:
        status = "watch"
        summary = f"давно не обновлялся ({int(age // 3600)}ч)"
    return _row(
        row_id=row_id,
        group=group,
        title=title,
        status=status,
        summary=summary,
        metrics={
            "path": str(path),
            "age_seconds": round(age, 1),
            "size_bytes": int(path.stat().st_size),
        },
        source=str(path),
    )


def _champion_rows(
    root: Path, now: datetime
) -> List[Dict[str, Any]]:
    path = root / "stats" / "automatic_publication_champion.json"
    payload = _read_json(path)
    if payload is None:
        return [
            _row(
                row_id="champion.active",
                group="publication",
                title="Чемпион / publication",
                status="fix",
                summary="нет отчёта automatic_publication_champion.json",
                source=str(path),
            )
        ]

    rows: List[Dict[str, Any]] = []
    suspended = bool(payload.get("publication_suspended"))
    degraded = bool(payload.get("active_degraded"))
    recommended = payload.get("recommended_rule_id")
    switched = bool(payload.get("switched"))
    active_rule = str(payload.get("active_rule_id") or "")
    tenure = payload.get("active_tenure_days")
    generated_age = _age_seconds(now, payload.get("generated_at_utc"))

    if suspended:
        status = "fix"
        summary = f"publication suspended: {payload.get('suspension_reason') or 'unknown'}"
    elif degraded:
        status = "watch"
        summary = "активный чемпион degraded"
    elif recommended and recommended != active_rule:
        status = "watch"
        summary = f"рекомендована смена → {str(recommended)[-24:]}"
    elif switched:
        status = "watch"
        summary = f"только что переключились: {payload.get('switch_reason')}"
    else:
        status = "ok"
        summary = "чемпион стабилен, смены не планируется"

    metrics: Dict[str, Any] = {
        "active_rule_id": active_rule,
        "recommended_rule_id": recommended,
        "tenure_days": tenure,
        "production_enabled": payload.get("production_enabled"),
        "duel_mode": payload.get("duel_mode"),
        "generated_age_seconds": generated_age,
    }
    evals = payload.get("evaluations") or {}
    active_eval = evals.get(active_rule) if isinstance(evals, dict) else None
    if isinstance(active_eval, dict):
        m = active_eval.get("metrics") or {}
        post = m.get("posterior") or {}
        metrics.update(
            {
                "hit_rate": m.get("hit_rate"),
                "resolved": m.get("resolved"),
                "posterior_lcb": post.get("lower"),
                "triggers_per_week": m.get("triggers_per_week"),
            }
        )
        if isinstance(m.get("hit_rate"), (int, float)) and m["hit_rate"] < 0.75:
            status = "watch" if status == "ok" else status
            summary = f"hit_rate низкий: {m['hit_rate']:.1%}"

    if generated_age is not None and generated_age > 6 * 3600 and status == "ok":
        status = "watch"
        summary = f"отчёт чемпиона устарел ({int(generated_age // 3600)}ч)"

    rows.append(
        _row(
            row_id="champion.active",
            group="publication",
            title="Чемпион / publication",
            status=status,
            summary=summary,
            metrics=metrics,
            source=str(path),
        )
    )

    cal = payload.get("prob_threshold_calibration") or {}
    if not isinstance(cal, dict) or not cal:
        by_rule = payload.get("prob_threshold_calibrations_by_rule") or {}
        if isinstance(by_rule, dict) and active_rule in by_rule:
            cal = by_rule.get(active_rule) or {}
    drought = cal.get("drought_relief") if isinstance(cal, dict) else None
    if isinstance(cal, dict) and cal:
        floor = cal.get("publish_floor") or cal.get("selected_threshold")
        selected = cal.get("selected") or {}
        drought_reason = None
        drought_applied = False
        if isinstance(drought, dict):
            drought_reason = drought.get("reason")
            drought_applied = bool(drought.get("applied"))
        if drought_applied:
            d_status = "watch"
            d_summary = f"drought relief ON ({drought_reason}), floor={floor}"
        elif drought_reason in {None, "volume_ok"}:
            d_status = "ok"
            d_summary = f"floor={floor}, drought={drought_reason or 'n/a'}"
        else:
            d_status = "watch"
            d_summary = f"floor={floor}, drought={drought_reason}"
        rows.append(
            _row(
                row_id="champion.lcb_drought",
                group="publication",
                title="LCB пол / drought v2",
                status=d_status,
                summary=d_summary,
                metrics={
                    "publish_floor": floor,
                    "selected_threshold": cal.get("selected_threshold"),
                    "selected_lcb": selected.get("lcb") if isinstance(selected, dict) else None,
                    "selected_hit_rate": (
                        selected.get("hit_rate") if isinstance(selected, dict) else None
                    ),
                    "drought_reason": drought_reason,
                    "drought_applied": drought_applied,
                    "combo_match_count": (
                        drought.get("combo_match_count") if isinstance(drought, dict) else None
                    ),
                    "recent_pass_count": (
                        drought.get("recent_pass_count") if isinstance(drought, dict) else None
                    ),
                },
                source=str(path),
            )
        )
    else:
        rows.append(
            _row(
                row_id="champion.lcb_drought",
                group="publication",
                title="LCB пол / drought v2",
                status="watch",
                summary="калибровка порога отсутствует",
                source=str(path),
            )
        )
    return rows


def _research_health_rows(root: Path, now: datetime) -> List[Dict[str, Any]]:
    path = root / "stats" / "research_health.json"
    payload = _read_json(path)
    if payload is None:
        return [
            _row(
                row_id="research.health",
                group="research",
                title="Research health",
                status="fix",
                summary="нет stats/research_health.json",
                source=str(path),
            )
        ]

    rows: List[Dict[str, Any]] = []
    overall = str(payload.get("overall") or "unknown")
    counts = payload.get("counts") or {}
    overall_status = {
        "ok": "ok",
        "warning": "watch",
        "critical": "fix",
        "skipped": "skipped",
    }.get(overall, "watch")
    rows.append(
        _row(
            row_id="research.health",
            group="research",
            title="Research health (сводка)",
            status=overall_status,
            summary=f"overall={overall}, critical={counts.get('critical', 0)}, warning={counts.get('warning', 0)}",
            metrics={
                "overall": overall,
                "counts": counts,
                "evaluated_at": payload.get("evaluated_at"),
                "age_seconds": _age_seconds(now, payload.get("evaluated_at")),
            },
            source=str(path),
        )
    )

    interesting = {
        "discovery.precision_shadow": "Discovery precision",
        "discovery.rare_precision_shadow": "Discovery rare-precision",
        "discovery.exact_four_shadow": "Discovery 4-factor",
        "discovery.primary": "Discovery primary",
        "pools.precision_shadow": "Пул precision",
        "pools.rare_precision_shadow": "Пул rare-precision",
        "pools.exact_four_shadow": "Пул 4-factor",
        "observations.flow": "Поток observations",
        "outcomes.reconciliation": "Исходы / reconcile",
        "disk.space": "Диск (research view)",
        "runtime.live_feed": "Live feed",
    }
    checks = payload.get("checks") or []
    if isinstance(checks, list):
        by_id = {
            str(item.get("id")): item
            for item in checks
            if isinstance(item, dict) and item.get("id")
        }
        for check_id, title in interesting.items():
            item = by_id.get(check_id)
            if not item:
                continue
            level = str(item.get("level") or "unknown")
            status = {
                "ok": "ok",
                "warning": "watch",
                "critical": "fix",
                "skipped": "skipped",
            }.get(level, "watch")
            rows.append(
                _row(
                    row_id=f"research.{check_id}",
                    group="research",
                    title=title,
                    status=status,
                    summary=str(item.get("message") or level),
                    metrics=item.get("metrics") if isinstance(item.get("metrics"), dict) else {},
                    source=str(path),
                )
            )
    return rows


def _shadow_ml_target_status(artifact: Mapping[str, Any]) -> str:
    status = str(artifact.get("status") or "")
    if status == "offline_ready":
        return "ok"
    if status in {"collecting", "candidate"}:
        return "watch"
    if not artifact:
        return "fix"
    return "watch"


def _shadow_ml_rows(root: Path, now: datetime) -> List[Dict[str, Any]]:
    specs = (
        (
            "shadow_ml.static",
            "Shadow ML static",
            root / "stats" / "shadow_ml_model.json",
            root / "data" / "shadow_ml_predictions.jsonl",
            False,
        ),
        (
            "shadow_ml.rolling",
            "Shadow ML rolling",
            root / "stats" / "shadow_ml_rolling_model.json",
            root / "data" / "shadow_ml_rolling_predictions.jsonl",
            False,
        ),
        (
            "shadow_ml.nn",
            "Shadow NN",
            root / "stats" / "shadow_ml_nn_model.json",
            root / "data" / "shadow_ml_nn_predictions.jsonl",
            True,
        ),
    )
    rows: List[Dict[str, Any]] = []
    for row_id, title, model_path, pred_path, nn_like in specs:
        artifact = _read_json(model_path)
        if artifact is None:
            rows.append(
                _row(
                    row_id=row_id,
                    group="shadow_ml",
                    title=title,
                    status="fix" if not nn_like else "watch",
                    summary="модель отсутствует",
                    metrics={"model_path": str(model_path)},
                    source=str(model_path),
                )
            )
            continue
        status = _shadow_ml_target_status(artifact)
        production = bool(artifact.get("production_applied"))
        summary = f"status={artifact.get('status')}, production_applied={production}"
        if production:
            status = "fix"
            summary = "production_applied=true (неожиданно для shadow)"
        targets = artifact.get("targets") if isinstance(artifact.get("targets"), dict) else {}
        trained = sum(
            1
            for payload in targets.values()
            if isinstance(payload, dict) and payload.get("trained")
        )
        reasons: List[str] = []
        for payload in targets.values():
            if not isinstance(payload, dict):
                continue
            for reason in payload.get("readiness_reasons") or []:
                text = str(reason)
                if text and text not in reasons:
                    reasons.append(text)
        pred_exists = pred_path.is_file()
        pred_age = (
            max(0.0, now.timestamp() - pred_path.stat().st_mtime) if pred_exists else None
        )
        if not pred_exists and status == "ok":
            status = "watch"
            summary = "модель есть, журнала предсказаний ещё нет"
        elif not pred_exists and nn_like and status == "watch":
            summary = (
                f"обучена (targets_trained={trained}), predictions пока нет; "
                f"reasons={','.join(reasons[:3]) or 'n/a'}"
            )
        rows.append(
            _row(
                row_id=row_id,
                group="shadow_ml",
                title=title,
                status=status,
                summary=summary,
                metrics={
                    "model_id": artifact.get("model_id"),
                    "artifact_status": artifact.get("status"),
                    "production_applied": production,
                    "targets_trained": trained,
                    "readiness_reasons": reasons[:6],
                    "predictions_present": pred_exists,
                    "predictions_age_seconds": (
                        None if pred_age is None else round(pred_age, 1)
                    ),
                    "created_at_utc": artifact.get("created_at_utc"),
                },
                source=str(model_path),
            )
        )
    return rows


def _reputation_rows(root: Path, now: datetime) -> List[Dict[str, Any]]:
    path = root / "stats" / "signal_reputation.json"
    payload = _read_json(path)
    if payload is None:
        return [
            _row(
                row_id="factors.reputation",
                group="factors",
                title="Signal reputation",
                status="watch",
                summary="модель reputation отсутствует",
                source=str(path),
            )
        ]
    age = _age_seconds(
        now,
        payload.get("updated_at_utc")
        or payload.get("generated_at_utc")
        or payload.get("created_at_utc"),
    )
    if age is None:
        age = max(0.0, now.timestamp() - path.stat().st_mtime)
    status = "ok"
    summary = "reputation модель на месте"
    if age > 36 * 3600:
        status = "fix"
        summary = f"reputation устарела ({int(age // 3600)}ч)"
    elif age > 12 * 3600:
        status = "watch"
        summary = f"reputation давно не обновлялась ({int(age // 3600)}ч)"
    return [
        _row(
            row_id="factors.reputation",
            group="factors",
            title="Signal reputation",
            status=status,
            summary=summary,
            metrics={"age_seconds": None if age is None else round(age, 1)},
            source=str(path),
        )
    ]


def _resource_rows(
    root: Path,
    now: datetime,
    runtime: Optional[Mapping[str, Any]],
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    usage = shutil.disk_usage(root)
    free_fraction = float(usage.free) / float(usage.total or 1)
    if usage.free < 512 * 1024 * 1024 or free_fraction < 0.05:
        status = "fix"
        summary = f"мало места: free={usage.free // (1024**3)}GiB"
    elif usage.free < 2 * 1024 * 1024 * 1024 or free_fraction < 0.10:
        status = "watch"
        summary = f"место заканчивается: free={usage.free // (1024**3)}GiB"
    else:
        status = "ok"
        summary = f"free={usage.free // (1024**3)}GiB / total={usage.total // (1024**3)}GiB"
    rows.append(
        _row(
            row_id="resources.disk",
            group="resources",
            title="Диск",
            status=status,
            summary=summary,
            metrics={
                "free_bytes": int(usage.free),
                "total_bytes": int(usage.total),
                "free_fraction": round(free_fraction, 4),
            },
            source=str(root),
        )
    )

    tmp = Path(os.environ.get("TMPDIR") or "/tmp")
    junk = 0
    try:
        for child in tmp.iterdir():
            name = child.name
            if name.startswith("goalbot-shadow-ml-") or name.startswith(
                "goalbot-shadow-ml-spool-"
            ):
                junk += 1
    except OSError:
        junk = -1
    if junk < 0:
        rows.append(
            _row(
                row_id="resources.tmp",
                group="resources",
                title="/tmp goalbot junk",
                status="watch",
                summary="не удалось прочитать /tmp",
                source=str(tmp),
            )
        )
    elif junk >= 8:
        rows.append(
            _row(
                row_id="resources.tmp",
                group="resources",
                title="/tmp goalbot junk",
                status="fix",
                summary=f"много orphan snapshot/spool: {junk}",
                metrics={"orphan_entries": junk},
                source=str(tmp),
            )
        )
    elif junk >= 3:
        rows.append(
            _row(
                row_id="resources.tmp",
                group="resources",
                title="/tmp goalbot junk",
                status="watch",
                summary=f"есть orphan snapshot/spool: {junk}",
                metrics={"orphan_entries": junk},
                source=str(tmp),
            )
        )
    else:
        rows.append(
            _row(
                row_id="resources.tmp",
                group="resources",
                title="/tmp goalbot junk",
                status="ok",
                summary=f"orphan snapshot/spool={junk}",
                metrics={"orphan_entries": junk},
                source=str(tmp),
            )
        )

    mem = None if runtime is None else runtime.get("memory")
    if isinstance(mem, Mapping):
        available_mb = mem.get("available_mb")
        swap_used_mb = mem.get("swap_used_mb")
        status = "ok"
        summary = f"available≈{available_mb}MiB"
        if isinstance(available_mb, (int, float)) and available_mb < 512:
            status = "fix"
            summary = f"мало RAM available≈{available_mb}MiB"
        elif isinstance(available_mb, (int, float)) and available_mb < 1536:
            status = "watch"
            summary = f"RAM available≈{available_mb}MiB"
        if isinstance(swap_used_mb, (int, float)) and swap_used_mb > 2048:
            status = "watch" if status == "ok" else status
            summary += f", swap_used≈{swap_used_mb}MiB"
        rows.append(
            _row(
                row_id="resources.memory",
                group="resources",
                title="Память",
                status=status,
                summary=summary,
                metrics=dict(mem),
            )
        )
    else:
        rows.append(
            _row(
                row_id="resources.memory",
                group="resources",
                title="Память",
                status="skipped",
                summary="нет runtime memory snapshot",
            )
        )

    service = None if runtime is None else runtime.get("service")
    if isinstance(service, Mapping):
        active = str(service.get("active") or "")
        if active == "active":
            status = "ok"
            summary = "goalbot-test active"
        elif active:
            status = "fix"
            summary = f"service={active}"
        else:
            status = "watch"
            summary = "service state unknown"
        rows.append(
            _row(
                row_id="runtime.service",
                group="runtime",
                title="Бот (systemd)",
                status=status,
                summary=summary,
                metrics=dict(service),
            )
        )
    else:
        rows.append(
            _row(
                row_id="runtime.service",
                group="runtime",
                title="Бот (systemd)",
                status="skipped",
                summary="нет runtime service snapshot",
            )
        )
    return rows


def evaluate_ops_status(
    root: os.PathLike[str] | str,
    *,
    now: Any = None,
    runtime: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Build a JSON-safe ops board from on-disk reports."""

    project = Path(root).resolve()
    current = _utc_now(now)
    rows: List[Dict[str, Any]] = []
    rows.extend(_resource_rows(project, current, runtime))
    rows.extend(_champion_rows(project, current))
    rows.extend(_research_health_rows(project, current))
    rows.extend(_shadow_ml_rows(project, current))
    rows.extend(_reputation_rows(project, current))
    rows.append(
        _file_age_row(
            row_id="journals.observations",
            group="runtime",
            title="Observation journal",
            path=project / "data" / "observation_history.jsonl",
            now=current,
            stale_watch_seconds=6 * 3600,
            stale_fix_seconds=36 * 3600,
            present_ok_summary="journal на месте",
            missing_status="fix",
        )
    )

    counts = {"ok": 0, "watch": 0, "fix": 0, "skipped": 0}
    worst = "ok"
    for row in rows:
        counts[row["status"]] = counts.get(row["status"], 0) + 1
        if _STATUS_RANK[row["status"]] > _STATUS_RANK[worst]:
            worst = row["status"]

    return {
        "schema_version": OPS_STATUS_SCHEMA_VERSION,
        "generated_at_utc": _iso(current),
        "root": str(project),
        "overall": worst if worst != "skipped" else "ok",
        "counts": counts,
        "rows": rows,
    }


def render_ops_status_table(
    report: Mapping[str, Any],
    *,
    include_skipped: bool = False,
) -> str:
    """Render a compact Markdown table for chat / docs."""

    rows = [
        row
        for row in (report.get("rows") or [])
        if isinstance(row, dict)
        and (include_skipped or row.get("status") != "skipped")
    ]
    lines = [
        f"Ops status @ {report.get('generated_at_utc')} | overall=**{report.get('overall')}** "
        f"(ok={ (report.get('counts') or {}).get('ok', 0) }, "
        f"watch={(report.get('counts') or {}).get('watch', 0)}, "
        f"fix={(report.get('counts') or {}).get('fix', 0)})",
        "",
        "| Статус | Контур | Что | Коротко |",
        "|--------|--------|-----|---------|",
    ]
    order = {"fix": 0, "watch": 1, "ok": 2, "skipped": 3}
    rows = sorted(
        rows,
        key=lambda row: (
            order.get(str(row.get("status")), 9),
            str(row.get("group") or ""),
            str(row.get("title") or ""),
        ),
    )
    for row in rows:
        status = _STATUS_LABEL.get(str(row.get("status")), str(row.get("status")))
        title = str(row.get("title") or "").replace("|", "/")
        summary = str(row.get("summary") or "").replace("|", "/")
        group = str(row.get("group") or "").replace("|", "/")
        lines.append(f"| {status} | {group} | {title} | {summary} |")
    return "\n".join(lines)
