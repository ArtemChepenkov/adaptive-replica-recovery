# V2 Task 4 — epochs, barrier и HTTP-источник V2

Дата: 29 ноября 2026 года.

## Что работает

ObservationAccumulator формирует rolling SLO-окно и короткие неперекрывающиеся epochs. Номинальный период epoch2с; в данных записаны фактические монотонные границы. Epoch использует интервал `[start,end)`: завершение ровно на правой границе попадёт в следующий epoch. Глобальное SLO-окно при этом уже содержит это завершение.

Успешные запросы дают p50/p95/p99 и среднюю задержку; ошибки учитываются отдельно. Пустое окно, all-errors и недостаточная выборка не получают фиктивную нулевую p99. UNKNOWN после локального drain остаётся в сыром журнале, но не входит в фактически завершённые запросы SLO.

После capture barrier создаётся отдельная cohort: planned time строго позже отметки источника. Глобальное окно продолжает включать все реальные завершения; плохие старые запросы не удаляются из результатов. Повтор текущего поколения идемпотентен, старое поколение и чужая/завершённая сессия отклоняются.

HTTP-интерфейсы:

```text
GET  /api/load/v2/metrics/current
POST /api/load/v2/barriers
     {"loadSessionId":"...","sourceInstanceId":"...","actionGeneration":7}
```

GET возвращает опубликованный cache, не создаёт новую sequence и не расходует pending crossings. RPS относятся к последнему закрытому epoch: немедленная публикация barrier не создаёт ложного провала RPS до нуля. Ранняя недоступность RPS отмечается отдельным флагом.

actionGeneration должен быть точным неотрицательным long: дроби, строки, null, boolean и переполнение не приводятся молча к другому поколению. Остановка и capture сериализуются по lifecycle; отметка не принимается после завершения engine, даже если архив ещё закрывается.

## Ограничение памяти и файлы

По умолчанию удерживается максимум65536 завершений; параметр `load.v2.max-observations`/`LOAD_V2_MAX_OBSERVATIONS` позволяет изменить предел. Epoch/barrier tails ограничены настройками64/8. Потеря актуальных записей отображается в qualityFlags, а не выдаётся за здоровую статистику. Просроченные записи удаляются и при приходе callbacks не по порядку.

Для каждого V2-запуска сохраняются:

- requests.csv — исходы отдельных запросов и их временные отметки;
- observations.jsonl — опубликованные snapshots;
- source.json — идентификаторы, settings, measurement, фактический buffer cap, hash, нагрузка и seed.

Полная история записывается на диск; в памяти остаётся ограниченный хвост. Файлы создаются в configured load.output-directory под идентификатором запуска. Старый API и CSV V1 сохранены. Для V2 старый metrics endpoint возвращает совместимое представление опубликованного snapshot.

V2 stop возвращает202 во время bounded drain и закрытия архива. До cleanupComplete=true новый запуск запрещён. После окончания статус становится STOPPED/COMPLETED/FAILED согласно фактическому исходу.

## Проверка

Тесты покрывают planned-versus-submitted фильтр, generation/idempotency, границы epochs, неизменный GET, однократные crossings, overflow и его окончание, bounded retention, all-errors/unknown, UTC rollback, canonical hash, RPS после barrier, out-of-order callbacks, HTTP400/409 и гонки завершения/остановки/capture.

Команда: `./gradlew :common-model:test :load-generator:test :experiment-runner:test` из `/mnt/c/diplom/experiment-platform` с Java17. Финальная проверка и XML сохраняются в [каталоге проверки](C:/diplom/results/coordinated-v2/implementation-2026-11-29).

Физические Kafka-эксперименты не запускались. Producer diagnostics сейчас отсутствуют в snapshot и означают unknown; дополнительные диагностические метрики относятся к последующим этапам. Новый режим Runner ещё не разрешён: сначала нужно подключить потребителя наблюдений, политику и actuator в Cruise Control.


## Итог общей проверки

BUILD SUCCESSFUL; все14Gradle-задач выполнены заново. common-model: 35 тестов, failures=0, errors=0, skipped=0; load-generator: 80 тестов, failures=0, errors=0, skipped=0; experiment-runner: 212 тестов, failures=0, errors=0, skipped=1 . Единственный пропуск — физический Docker-тест, включаемый отдельно. Журнал: [gradle-test.log](C:/diplom/results/coordinated-v2/implementation-2026-11-29/gradle-test.log); [сводка и hashes исходников](C:/diplom/results/coordinated-v2/implementation-2026-11-29/test-summary.json).
