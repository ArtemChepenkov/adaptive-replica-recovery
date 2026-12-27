# Отчёты по реализации

После выполнения каждой задачи плана сохранять отдельный отчёт в
`docs/implementation/task-NN-<краткое-название>.md` и добавлять ссылку в этот список.
При доработке задачи обновлять её существующий отчёт.

В отчёте указывать, что реализовано, какие файлы и команды используются,
как проверена работа, фактические результаты и оставшиеся ограничения.
Различать выполненные проверки и запланированные действия.

Журналы и исходные результаты экспериментов хранить отдельно в `docs/experiments/`
и ссылаться на них из отчёта.

- [Task 1 — общие контракты и сборка](task-01-common-contracts-and-build.md)
- [Task 2 — базовый стенд Kafka и Cruise Control](task-02-base-kafka-cruise-control-lab.md)
- [Task 3 — ядро open-loop генератора нагрузки](task-03-open-loop-load-generator.md)
- [Task 4 — метрики и HTTP API генератора](task-04-load-metrics-and-http-api.md)
- [Task 5 — состояния Runner и файловые результаты](task-05-runner-state-and-result-store.md)
- [Task 6 — оркестрация и REST API Runner](task-06-experiment-orchestration-api.md)
- [Task 7 — интерфейс и сценарные скрипты](task-07-experiment-ui-and-scripts.md)
- [Task 8 — служебный мониторинг](task-08-lab-monitoring.md)
- [Task 9 — профили ресурсов, отказы и калибровка](task-09-lab-profiles-and-faults.md)
- [Task 10 — контракты и конфигурация контроллера](task-10-recovery-control-config.md)
- [Task 11 — метрики, прогресс и политика AIMD](task-11-aimd-recovery-controller.md)
- [Task 12 — применение адаптивного лимита и HTTP-статус](task-12-dynamic-recovery-throttle.md)
- [Task 13 — приоритет восстановления реплик по риску](task-13-risk-aware-recovery-order.md)
- [Task 14 — сквозная приёмка восстановления](task-14-end-to-end-acceptance.md)
- [Task 15 — итоговая серия и анализ](task-15-final-experiments-and-analysis.md)

## Новая версия — согласованное управление R/C

Нумерация ниже относится к плану V2 от28ноября2026года и не заменяет отчёты первой версии.

- [V2 Task 1 — контракты и конфигурация](v2-task-01-control-contracts.md)
- [V2 Task 2 — протокол наблюдений и действий](v2-task-02-observation-protocol.md)
- [V2 Task 3 — учёт отправок и ожидающих запросов](v2-task-03-request-observations.md)
- [V2 Task 4 — epochs, barrier и HTTP-источник](v2-task-04-epochs-and-barriers.md)
- [V2 Task 5 — асинхронные наблюдения и прогресс](v2-task-05-async-observation-provider.md)
- [V2 Task 6 — политика управления скоростью](v2-task-06-rate-policy.md)
- [V2 Task 7 — согласованная политика R/C и проверка эффекта](v2-task-07-coordinated-policy.md)
- [V2 Task 8 — применение ограничений и владение настройками](v2-task-08-actuator-and-ownership.md)
- [V2 Task 9 — координатор в Executor](v2-task-09-executor-integration.md)
- [V2 Task 10 — протокол запуска Runner → Cruise Control](v2-task-10-runner-control-protocol.md)
- [V2 Task 11 — общий горизонт измерений](v2-task-11-measurement-lifecycle.md)
- [V2 Task 12 — квоты, данные и ресурсные профили](v2-task-12-reproducible-fixtures.md)
- [V2 Task 13 — метрики и анализ результатов](v2-task-13-result-analysis.md)
- [V2 Task 14 — интерфейс и CLI](v2-task-14-ui-and-cli.md)
- [V2 Task 15 — техническая приёмка](v2-task-15-technical-acceptance.md)
- [V2 Task 16 — пилот исполнительных механизмов](v2-task-16-actuator-pilot.md)
- [V2 Task 17 — фиксация протокола и независимый подбор baseline, завершён](v2-task-17-frozen-experiment-protocol.md)

[Итог Tasks 1–15 на 23 декабря 2026 года](v2-tasks-01-15-status.md). Task 16 завершён: контроль, R/C и длительность прошли пилот. Task 17 завершён; основная серия Tasks 18–20 не запущена.
