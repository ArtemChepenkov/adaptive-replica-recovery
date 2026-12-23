# V2 Task 9 — координатор в Executor

Проверено 1 декабря 2026 года. Новый RecoveryControlCoordinator связан с существующими Executor и ExecutionTaskManager, а не с отдельным исполнителем перемещений.

Независимый таймер читает кэши наблюдений/прогресса и вычисляет решения. Медленные HTTP, Kafka Admin и применение настроек выполняются вне него. Сначала сохраняется исходное состояние lease, затем подтверждаются начальные R/C. Обычное повышение ждёт source barrier; reset источника переполучает barrier, старые callbacks ограждены поколением. Начальное разрешение admission равно нулю до готовности управления.

Допуск новых задач ограничен минимумом фактического cap и последнего подтверждённого C. Уменьшение C ниже A не отменяет активные задачи. Подтверждённое увеличение будит Executor даже без завершения прежней задачи. Порядок по риску сохраняется для pending. Прогресс учитывает оставшийся план; перемещения без копирования не требуют фиктивных log-dir запросов.

Метрики штатного inter-broker adjuster не записывают ограничения во время владения V2; исходно включённый MinISR остаётся механизмом безопасности. Leadership-регулирование отдельно. Ручное изменение управляемых настроек получает HTTP409 с владельцем. На остановке закрываются источники и проверяются завершение/отмена scoped reassignments и восстановление исходных параметров. Неподтверждённая очистка блокирует следующее выполнение; timeout не выдаётся за удалённый rollback.

GET recovery_control сохраняет legacy-поля и добавляет coordinatedControl: requested/applied, R/C/A, фаза, причина, signed/unknown progress и эффекты. CONFIRMED action остаётся неизменным, поздняя barrier записывается отдельно.

Проверка через обычный Gradle CC: 207 тестов PASS, 0 failures/errors/skips; Checkstyle main/test и SpotBugs main/test PASS. Включены новые coordinator/Executor/REST tests, прежние recovery/throttle tests, ConcurrencyAdjusterTest и ExecutionTaskManagerTest. [Evidence, XML, исходники и анализаторы](../../results/coordinated-v2/task09-10-2026-12-01/test-summary.json).

OpenAPI генерируется сборкой и сохранён отдельно от исходного snapshot. Полный CC suite и физическая приёмка Kafka относятся к Task15; этот targeted прогон их не заменяет. Commit/push не выполнялись.
