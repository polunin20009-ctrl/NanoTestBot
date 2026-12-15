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
    "ok": "ОК",
    "watch": "СМОТРЕТЬ",
    "fix": "ЧИНИТЬ",
    "skipped": "ПРОПУСК",
}
_GROUP_LABEL = {
    "runtime": "работа бота",
    "publication": "публикация",
    "research": "исследование",
    "shadow_ml": "теневой ML",
    "factors": "факторы",
    "resources": "ресурсы",
}
_ARTIFACT_STATUS_RU = {
    "offline_ready": "готова к тени",
    "collecting": "ещё копит данные",
    "candidate": "кандидат",
}
_DROUGHT_REASON_RU = {
    "volume_ok": "объём сигналов в норме",
    "volume_low": "мало сигналов",
    "lcb_drop": "просадка LCB",
    "disabled": "облегчение выключено",
}
_READINESS_REASON_RU = {
    "offline_min_span_days": "мало дней истории для полной готовности",
    "offline_min_fixtures": "мало матчей для полной готовности",
    "offline_min_rows": "мало строк для полной готовности",
    "offline_min_class_fixtures": "мало матчей по классам",
    "offline_min_split_fixtures": "мало матчей в holdout/calibration",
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


def _fmt_hours(seconds: float) -> str:
    hours = int(seconds // 3600)
    if hours <= 0:
        minutes = max(1, int(seconds // 60))
        return f"{minutes} мин"
    return f"{hours} ч"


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
        summary = f"слишком старый ({_fmt_hours(age)})"
    elif age >= stale_watch_seconds:
        status = "watch"
        summary = f"давно не обновлялся ({_fmt_hours(age)})"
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
                title="Чемпион публикации",
                status="fix",
                summary="нет отчёта чемпиона — нечем проверить правило",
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
        reason = payload.get("suspension_reason") or "причина не указана"
        status = "fix"
        summary = f"публикация остановлена ({reason})"
    elif degraded:
        status = "watch"
        summary = "активный чемпион в деградации"
    elif recommended and recommended != active_rule:
        status = "watch"
        summary = f"селектор предлагает сменить правило (…{str(recommended)[-20:]})"
    elif switched:
        reason = payload.get("switch_reason") or "причина не указана"
        status = "watch"
        summary = f"только что сменили чемпиона ({reason})"
    else:
        status = "ok"
        if isinstance(tenure, (int, float)):
            summary = f"чемпион стабилен уже {float(tenure):.1f} дн., смены не планируется"
        else:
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
            summary = f"низкая точность чемпиона: {m['hit_rate']:.1%}"

    if generated_age is not None and generated_age > 6 * 3600 and status == "ok":
        status = "watch"
        summary = f"отчёт чемпиона устарел ({_fmt_hours(generated_age)})"

    rows.append(
        _row(
            row_id="champion.active",
            group="publication",
            title="Чемпион публикации",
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
        drought_ru = _DROUGHT_REASON_RU.get(
            str(drought_reason or ""), str(drought_reason or "нет данных")
        )
        if drought_applied:
            d_status = "watch"
            d_summary = (
                f"включён режим засухи ({drought_ru}), порог публикации {floor}"
            )
        elif drought_reason in {None, "volume_ok"}:
            d_status = "ok"
            d_summary = f"порог публикации {floor}, {drought_ru}"
        else:
            d_status = "watch"
            d_summary = f"порог публикации {floor}, засуха: {drought_ru}"
        rows.append(
            _row(
                row_id="champion.lcb_drought",
                group="publication",
                title="Порог вероятности и засуха",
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
                title="Порог вероятности и засуха",
                status="watch",
                summary="нет калибровки порога публикации",
                source=str(path),
            )
        )
    return rows


def _research_check_summary(
    check_id: str,
    *,
    level: str,
    metrics: Mapping[str, Any],
) -> str:
    """Human Russian summary for known research-health check ids."""

    failures = metrics.get("failures")
    not_admitted = metrics.get("not_admitted")
    occupied = metrics.get("occupied")
    capacity = metrics.get("capacity")
    age = metrics.get("age_seconds")
    free_bytes = metrics.get("free_bytes")

    if check_id.startswith("discovery."):
        name = {
            "discovery.precision_shadow": "точного",
            "discovery.rare_precision_shadow": "редко-точного",
            "discovery.exact_four_shadow": "4-факторного",
            "discovery.primary": "основного",
        }.get(check_id, "исследовательского")
        if level == "ok":
            return f"поиск {name} правил идёт по расписанию"
        if level == "critical":
            if isinstance(failures, (int, float)) and failures:
                return f"поиск {name} правил несколько раз подряд падает ({int(failures)})"
            return f"поиск {name} правил в критическом состоянии"
        if level == "warning":
            return f"поиск {name} правил стоит проверить"
        return f"поиск {name} правил временно не оценивается"

    if check_id.startswith("pools."):
        name = {
            "pools.precision_shadow": "точных",
            "pools.rare_precision_shadow": "редко-точных",
            "pools.exact_four_shadow": "4-факторных",
            "pools.primary": "основных",
        }.get(check_id, "теневых")
        occ = (
            f"{occupied}/{capacity}"
            if occupied is not None and capacity is not None
            else "н/д"
        )
        if level == "ok":
            return f"пул {name} правил в порядке ({occ})"
        if isinstance(not_admitted, (int, float)) and int(not_admitted) > 0:
            return (
                f"пул {name} правил не принял {int(not_admitted)} кандидатов "
                f"(занято {occ})"
            )
        if level == "critical":
            return f"пул {name} правил переполнен или сломан ({occ})"
        return f"пул {name} правил требует внимания ({occ})"

    if check_id == "observations.flow":
        if level == "skipped":
            return "сейчас нет матчей, за которыми нужно следить — это не авария"
        if level == "ok":
            return "поток наблюдений идёт"
        if isinstance(age, (int, float)):
            return f"поток наблюдений затих уже {_fmt_hours(float(age))}"
        return "поток наблюдений требует внимания"

    if check_id == "outcomes.reconciliation":
        if level == "ok":
            return "исходы матчей закрываются вовремя"
        return "есть матчи, у которых слишком долго нет исхода"

    if check_id == "disk.space":
        if isinstance(free_bytes, (int, float)):
            free_gib = int(float(free_bytes) // (1024**3))
            if level == "ok":
                return f"места на диске хватает (~{free_gib} ГиБ свободно)"
            return f"мало места на диске (~{free_gib} ГиБ свободно)"
        return "проверка диска без цифр"

    if check_id == "runtime.live_feed":
        if level == "ok":
            if isinstance(age, (int, float)):
                return f"живой фид матчей отвечает (задержка ~{int(age)} с)"
            return "живой фид матчей отвечает"
        return "живой фид матчей молчит или запаздывает"

    return {
        "ok": "всё в порядке",
        "warning": "стоит обратить внимание",
        "critical": "нужна починка",
        "skipped": "сейчас не оценивается",
    }.get(level, "состояние неизвестно")


def _research_health_rows(root: Path, now: datetime) -> List[Dict[str, Any]]:
    path = root / "stats" / "research_health.json"
    payload = _read_json(path)
    if payload is None:
        return [
            _row(
                row_id="research.health",
                group="research",
                title="Здоровье исследований",
                status="fix",
                summary="нет сводного отчёта по исследованиям",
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
    critical_n = int(counts.get("critical") or 0)
    warning_n = int(counts.get("warning") or 0)
    if overall_status == "ok":
        overall_summary = "все проверки исследований в норме"
    elif overall_status == "fix":
        overall_summary = (
            f"есть критичные проблемы исследований "
            f"(критичных: {critical_n}, предупреждений: {warning_n})"
        )
    elif overall_status == "watch":
        overall_summary = (
            f"есть предупреждения по исследованиям "
            f"(критичных: {critical_n}, предупреждений: {warning_n})"
        )
    else:
        overall_summary = "сводка исследований сейчас не оценивается"
    rows.append(
        _row(
            row_id="research.health",
            group="research",
            title="Здоровье исследований",
            status=overall_status,
            summary=overall_summary,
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
        "discovery.precision_shadow": "Поиск точных комбинаций",
        "discovery.rare_precision_shadow": "Поиск редко-точных комбинаций",
        "discovery.exact_four_shadow": "Поиск 4-факторных комбинаций",
        "discovery.primary": "Основной поиск правил",
        "pools.precision_shadow": "Пул точных комбинаций",
        "pools.rare_precision_shadow": "Пул редко-точных комбинаций",
        "pools.exact_four_shadow": "Пул 4-факторных комбинаций",
        "observations.flow": "Поток наблюдений",
        "outcomes.reconciliation": "Закрытие исходов",
        "disk.space": "Место на диске (исследования)",
        "runtime.live_feed": "Живой фид матчей",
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
            metrics = (
                item.get("metrics") if isinstance(item.get("metrics"), dict) else {}
            )
            rows.append(
                _row(
                    row_id=f"research.{check_id}",
                    group="research",
                    title=title,
                    status=status,
                    summary=_research_check_summary(
                        check_id, level=level, metrics=metrics
                    ),
                    metrics=metrics,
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
            "Теневая ML (обычная)",
            root / "stats" / "shadow_ml_model.json",
            root / "data" / "shadow_ml_predictions.jsonl",
            False,
        ),
        (
            "shadow_ml.rolling",
            "Теневая ML (скользящая)",
            root / "stats" / "shadow_ml_rolling_model.json",
            root / "data" / "shadow_ml_rolling_predictions.jsonl",
            False,
        ),
        (
            "shadow_ml.nn",
            "Теневая нейросеть",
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
                    summary="модель ещё не обучена / файл отсутствует",
                    metrics={"model_path": str(model_path)},
                    source=str(model_path),
                )
            )
            continue
        status = _shadow_ml_target_status(artifact)
        production = bool(artifact.get("production_applied"))
        artifact_status = str(artifact.get("status") or "")
        status_ru = _ARTIFACT_STATUS_RU.get(artifact_status, artifact_status or "неизвестно")
        summary = f"{status_ru}; в Telegram не вмешивается"
        if production:
            status = "fix"
            summary = "модель случайно помечена как боевая — так быть не должно"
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
        reasons_ru = [
            _READINESS_REASON_RU.get(reason, reason) for reason in reasons[:3]
        ]
        pred_exists = pred_path.is_file()
        pred_age = (
            max(0.0, now.timestamp() - pred_path.stat().st_mtime) if pred_exists else None
        )
        if not pred_exists and status == "ok":
            status = "watch"
            summary = "модель есть, но теневых прогнозов ещё не писала"
        elif not pred_exists and nn_like and status == "watch":
            reason_text = "; ".join(reasons_ru) if reasons_ru else "причина не указана"
            summary = (
                f"обучена ({trained} голов), прогнозов пока нет; {reason_text}"
            )
        elif status == "watch" and reasons_ru:
            summary = f"{status_ru}: {'; '.join(reasons_ru)}"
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
                title="Репутация сигналов",
                status="watch",
                summary="модели репутации сигналов нет",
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
    summary = "модель репутации сигналов на месте"
    if age > 36 * 3600:
        status = "fix"
        summary = f"репутация сигналов устарела ({_fmt_hours(age)})"
    elif age > 12 * 3600:
        status = "watch"
        summary = f"репутация сигналов давно не обновлялась ({_fmt_hours(age)})"
    return [
        _row(
            row_id="factors.reputation",
            group="factors",
            title="Репутация сигналов",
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
    free_gib = usage.free // (1024**3)
    total_gib = usage.total // (1024**3)
    if usage.free < 512 * 1024 * 1024 or free_fraction < 0.05:
        status = "fix"
        summary = f"критически мало места: свободно ~{free_gib} ГиБ"
    elif usage.free < 2 * 1024 * 1024 * 1024 or free_fraction < 0.10:
        status = "watch"
        summary = f"место заканчивается: свободно ~{free_gib} ГиБ"
    else:
        status = "ok"
        summary = f"свободно ~{free_gib} ГиБ из {total_gib} ГиБ"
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
                title="Временные файлы обучения",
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
                title="Временные файлы обучения",
                status="fix",
                summary=f"много брошенных временных папок обучения: {junk}",
                metrics={"orphan_entries": junk},
                source=str(tmp),
            )
        )
    elif junk >= 3:
        rows.append(
            _row(
                row_id="resources.tmp",
                group="resources",
                title="Временные файлы обучения",
                status="watch",
                summary=f"есть брошенные временные папки обучения: {junk}",
                metrics={"orphan_entries": junk},
                source=str(tmp),
            )
        )
    else:
        rows.append(
            _row(
                row_id="resources.tmp",
                group="resources",
                title="Временные файлы обучения",
                status="ok",
                summary=f"брошенных временных папок нет (сейчас {junk})",
                metrics={"orphan_entries": junk},
                source=str(tmp),
            )
        )

    mem = None if runtime is None else runtime.get("memory")
    if isinstance(mem, Mapping):
        available_mb = mem.get("available_mb")
        swap_used_mb = mem.get("swap_used_mb")
        status = "ok"
        summary = f"свободно около {available_mb} МиБ"
        if isinstance(available_mb, (int, float)) and available_mb < 512:
            status = "fix"
            summary = f"очень мало свободной памяти: ~{available_mb} МиБ"
        elif isinstance(available_mb, (int, float)) and available_mb < 1536:
            status = "watch"
            summary = f"свободной памяти маловато: ~{available_mb} МиБ"
        if isinstance(swap_used_mb, (int, float)) and swap_used_mb > 2048:
            status = "watch" if status == "ok" else status
            summary += f", своп занят ~{swap_used_mb} МиБ"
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
                summary="нет данных о памяти в этом запуске",
            )
        )

    service = None if runtime is None else runtime.get("service")
    if isinstance(service, Mapping):
        active = str(service.get("active") or "")
        if active == "active":
            status = "ok"
            summary = "сервис бота запущен"
        elif active:
            status = "fix"
            summary = f"сервис бота в состоянии «{active}»"
        else:
            status = "watch"
            summary = "состояние сервиса бота неизвестно"
        rows.append(
            _row(
                row_id="runtime.service",
                group="runtime",
                title="Сервис бота",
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
                title="Сервис бота",
                status="skipped",
                summary="нет данных о сервисе в этом запуске",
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
            title="Журнал наблюдений",
            path=project / "data" / "observation_history.jsonl",
            now=current,
            stale_watch_seconds=6 * 3600,
            stale_fix_seconds=36 * 3600,
            present_ok_summary="журнал наблюдений на месте",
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
    counts = report.get("counts") or {}
    overall = str(report.get("overall") or "ok")
    overall_ru = {
        "ok": "всё в порядке",
        "watch": "есть на что смотреть",
        "fix": "есть что чинить",
    }.get(overall, overall)
    lines = [
        f"Статус на {report.get('generated_at_utc')} — **{overall_ru}** "
        f"(ок={counts.get('ok', 0)}, смотреть={counts.get('watch', 0)}, "
        f"чинить={counts.get('fix', 0)})",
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
        group_key = str(row.get("group") or "")
        group = _GROUP_LABEL.get(group_key, group_key).replace("|", "/")
        lines.append(f"| {status} | {group} | {title} | {summary} |")
    return "\n".join(lines)
