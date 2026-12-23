# V2 Task 3 — учёт отправок и ожидающих запросов

Дата: 29 ноября 2026 года.

Генератор расширен для обратной связи, которой не нужно ждать окончания всех медленных запросов.

## Реализация

OpenLoopLoadEngine сохраняет плановое время, фактический вызов send и завершение в единой монотонной шкале своего запуска. Задержка по-прежнему считается от планового времени, включая отставание планировщика. Отправка остаётся open-loop.

Счётчики planned, actuallySubmitted, completed и successful различаются. Planned вычисляется по расписанию, включая отправки, до которых scheduler ещё не дошёл. После остановки планирование фиксируется, поздние ответы ещё учитываются. Elapsed читается без блокировки; counters используют отдельный короткий lock без I/O и не захватывают send-monitor.

PendingRequestTracker хранит только активные запросы. Он отдаёт их количество и возраст старшего; sample считает каждое новое превышение целевого ожидания ровно один раз. peek читает gauges и не расходует этот сигнал. Barrier фильтрует по planned time: поздняя фактическая отправка старого запроса не становится новым наблюдением.

RequestObservation содержит session/source, временные отметки и SUCCESS/ERROR/UNKNOWN. Реальный callback с TimeoutException — завершение с ошибкой. Локальный deadline drain без callback — UNKNOWN: он записывается в raw, удаляется из pending, но не увеличивает actual completed в V2. Поздний callback не создаёт второе завершение.

Старые конструкторы и шестиколоночный CSV V1 сохранены. Явный CSV V2 сохраняет прежние первые шесть колонок и добавляет schemaVersion, session/source, planned/submitted/completed elapsed и outcome.

Прежний предел drain10с сохранён для V1. Явный V2 допускает bounded drain до30с, соответствующих текущему delivery timeout производителя. Сессия не объявляется очищенной, пока завершение и закрытие логов не закончены.

## Проверка

RED новых API подтверждён до реализации. Отдельный semantic RED показал смешивание UNKNOWN и реального completed; после исправления фактические завершения и неизвестные исходы разведены.

Тесты проверяют ожидание без callback, однократность пересечения, строгую границу barrier, peek без расходования сигнала, плановый backlog, временные отметки, UTC correction, duplicate/late callbacks, настоящий TimeoutException и CSV V1/V2.

Команда:

```bash
cd /mnt/c/diplom/experiment-platform
JAVA_HOME=/home/artem/.gradle/jdks/eclipse_adoptium-17-amd64-linux.2 ./gradlew \
  :load-generator:test --tests '*PendingRequestTrackerTest' \
  --tests '*OpenLoopLoadEngineTest' --tests '*RawRequestLogTest' \
  --offline --no-daemon --max-workers=2
```

Финальная проверка выполняется без временных исключений тестов; журнал и XML находятся в [каталоге проверки](C:/diplom/results/coordinated-v2/implementation-2026-11-29).

Это инфраструктура наблюдений, не новый регулятор. Unknown означает отсутствие наблюдавшегося ответа, а не доказанную потерю сообщения.


## Итог общей проверки

BUILD SUCCESSFUL; все14Gradle-задач выполнены заново. common-model: 35 тестов, failures=0, errors=0, skipped=0; load-generator: 80 тестов, failures=0, errors=0, skipped=0; experiment-runner: 212 тестов, failures=0, errors=0, skipped=1 . Единственный пропуск — физический Docker-тест, включаемый отдельно. Журнал: [gradle-test.log](C:/diplom/results/coordinated-v2/implementation-2026-11-29/gradle-test.log); [сводка и hashes исходников](C:/diplom/results/coordinated-v2/implementation-2026-11-29/test-summary.json).
