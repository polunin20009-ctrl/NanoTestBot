# Ops status board

Read-only сводка по живым контурам бота и по «тонким местам», которые
со временем могут сломаться даже если сейчас всё зелёное:

- чемпион / LCB / drought и давность последнего ALLOW
- research discovery/pools, очередь retries, незакрытые исходы
  (отказ пула принять лишних кандидатов при живом лимите — нормальная жизнь пула и даёт ОК;
  переполнение, битые счётчики и отложенный портфель перехода остаются ЧИНИТЬ)
- долгие discovery-воркеры (running hours)
- shadow ML (static/rolling/NN) + свежесть prediction-журналов
- факторы / reputation / 2H-статы / ROI-леджер
- журналы: observations, decision snapshots, market benchmark, shadow candidates
- хранилище: multi-GiB SQLite-индексы, сумма research DB, архивы `.jsonl.gz`
  (журналы/архивы не удаляются; maint может безопасно сжать derived market index)
- ресурсы: диск, `/tmp`, память, systemd

Не меняет Telegram, не пишет в research SQLite и не промоутит модели. Только
читает уже существующие отчёты/файлы под корнем проекта и ставит метки:

| Статус | Значение |
|--------|----------|
| `ok` / ОК | работает как задумано |
| `watch` / СМОТРЕТЬ | живо, но стоит глянуть |
| `fix` / ЧИНИТЬ | сломано / деградировало / критично устарело |
| `skipped` / ПРОПУСК | нет runtime-данных для проверки |

Колонки «Что» и «Коротко» всегда на понятном русском: без сырых
английских сообщений research-health и без внутренних кодов статусов.

Схема отчёта: `ops_status_v2`.

## Команда

```bash
/root/goalbot_test/venv/bin/python scripts/report_ops_status.py --write
```

Печатает Markdown-таблицу и атомарно пишет `stats/ops_status.json`.

Полезные флаги:

- `--json` — полный JSON в stdout
- `--include-skipped` — показать и SKIP-строки
- `--service-unit goalbot-test.service` — какой unit проверить

## Модуль

`ops_status.evaluate_ops_status(root, now=..., runtime=...)` собирает отчёт.
`ops_status.render_ops_status_table(report)` рисует таблицу для чата.

`runtime` опционален: скрипт сам подставляет `memory` из `/proc/meminfo` и
`systemctl is-active`. В тестах runtime передаётся явно.
