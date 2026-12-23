# V2 Task 10 — запуск Runner → Cruise Control

Проверено 1 декабря 2026 года.

Runner передаёт явные recovery_control_mode, recovery_control_session и recovery_control_config_sha256 для COORDINATED/COORDINATED_RATE_ONLY. Boolean-only запрос сохраняет legacy-путь. Глобальный switch V2 в CC по умолчанию выключен. Неполные, повторные и противоречивые параметры отклоняются; REMOVE_BROKER с управлением V2 отклоняется до воздействия. Dry-run не захватывает lease.

До Kafka mutation обе стороны проверяют schema2 источника, session, настройки и canonical controlHash. Подготовленный запрос передаётся существующим executeProposals overload. Preflight использует ограниченные запросы и монотонную свежесть; runtime coordinator получает собственный источник, не выдаёт preflight cache за текущее наблюдение.

Результат содержит normalized-control.json, control-source.json, actions.jsonl и observations.jsonl. Указаны software revision при наличии и UNAVAILABLE при отсутствии сведений. Идентификаторы/хеши предотвращают противоречивые повторы; журналы имеют ограниченный индекс. Подтверждённое действие и поздняя barrier/эффект различаются.

Runner не сохраняет и не восстанавливает Kafka R/C параллельно lease CC для COORDINATED. FIXED/STOCK/legacy сохраняют прежний механизм. Optional resource cache публикует только известные выделенные/измеренные ёмкости; отсутствие знаменателя даёт unknown. Endpoint читает кэш, а не запускает сбор метрик под HTTP-запросом.

Root protocol/effects отдельно проверены общим прогоном 347 тестов (346 PASS, один opt-in Docker skip); после подключения жизненного цикла — 386 (385 PASS, один skip). [Проверенный root-срез](../../results/coordinated-v2/task11-12-platform-2026-11-30/test-summary.json). CC: 207 PASS вместе с регрессией штатного adjuster/TaskManager и Checkstyle/SpotBugs main/test. [CC evidence](../../results/coordinated-v2/task09-10-2026-12-01/test-summary.json).

Физический end-to-end запуск нового метода остаётся Task15. Старые исторические результаты не менялись. Staging, commit и push не выполнялись.
