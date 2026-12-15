# Ops status board

Read-only сводка по живым контурам бота: чемпион/LCB/drought, research
discovery/pools, shadow ML (static/rolling/NN), reputation, диск, `/tmp`,
память и systemd.

Не меняет Telegram, не пишет в research SQLite и не промоутит модели. Только
читает уже существующие отчёты под корнем проекта и ставит метки:

| Статус | Значение |
|--------|----------|
| `ok` / ОК | работает как задумано |
| `watch` / СМОТРЕТЬ | живо, но стоит глянуть |
| `fix` / ЧИНИТЬ | сломано / деградировало / критично устарело |
| `skipped` / ПРОПУСК | нет runtime-данных для проверки |

Колонки «Что» и «Коротко» всегда на понятном русском: без сырых
английских сообщений research-health и без внутренних кодов статусов.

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
