# V2 Task 8 — применение ограничений и владение настройками

Дата: 30 ноября 2026 года.

## Что реализовано

Добавлены `RecoveryActuator`, `RecoveryControlLease` и реальные Kafka/CC adapters. Один ограниченный actor последовательно читает настройки, применяет действие и проверяет read-back. В очереди остаётся максимум одна ожидающая управляющая команда; более новое поколение может заменить ещё не отправленную команду. Статус REQUESTED не означает запись настроек, а подтверждение записи не означает измеренное изменение пропускной способности.

Lease резервирует локальный scope ExecutionConcurrencyManager до первых записей. Полный исходный снимок включает отдельные leader/follower replication rates, topic throttle lists, происхождение dynamic/inherited конфигурации, nullable requested global C и relevant adjuster flags. У менеджера добавлены чтение nullable requested C и hard cap; setter отклоняет неположительные и превышающие жёсткий предел значения.

KafkaBackend использует Admin напрямую, чтобы различать частичный результат по ресурсам и восстанавливать provenance. Старый ReplicationThrottleHelper сохранён для V1. Это уточнение первоначального плана: его обычная очистка не должна присваивать себе V2-настройки. Для V2 Task 9 передаст helper null throttle и whole-plan replica lists новому владельцу.

Первый FALLBACK-командный профиль применяет R+C, добавляет необходимые replica entries с сохранением существующих и wildcard `*`, отключает только предоставленные inter-broker metric-adjuster flags. MinISR не отключается. Реальные Executor getters/setters для FlagAccess подключаются в Task 9.

## Подтверждение, ошибки и завершение

Действие имеет общий deadline на чтения/записи всех брокеров, до двух повторов с read-back и backoff 250/500 мс в пределах бюджета. Unified confirmedLimits публикуются только при полном согласованном результате; частичная запись получает PARTIAL/FAILED с per-broker состоянием. Очередной запрос не отправляется поверх неопределённого результата прежней записи.

Поздний callback не запускает вторую запись после fence. Отмена future не доказывает отмену уже отправленного Kafka-запроса. Timeout, сетевой/повторяемый или иной неоднозначный исход сохраняет unsettled state. Успешное завершение либо явный неповторяемый отказ брокера различаются с неопределённостью. Cleanup не объявляется успешной при unsettled writes.

Перед восстановлением lease закрывается для обычных команд; restore идёт через тот же actor. Каждый ресурс восстанавливается только если текущее значение совпадает с последним принадлежащим этому владельцу или его ещё проверяемой попыткой. Изменённые извне значения не перезаписываются. Исходный dynamic override возвращается точно; исходное наследование восстанавливается DELETE и проверкой отсутствия override, даже если внешний default за это время изменился. Nullable requested C возвращается как null, а не как подстановка старого effective значения.

Успешный повтор restore идемпотентен. Потеря владения или неподтверждённая очистка сохраняет reservation; Task 9 должен блокировать новую операцию. Порядок нормального завершения: lease.close → actuator.restore(lease) → подтверждение → actuator.close. Общий Kafka Admin не закрывается.

Это локальное владение и сравнение прочитанных значений, а не распределённый Kafka CAS. Отправленную удалённую запись нельзя отменить только отменой Java future; неоднозначный исход остаётся ошибкой управления.

## Проверка

Общий Gradle-прогон: 168 тестов, failures=0, errors=0, skipped=0. Новых тестов actuator/lease — 16, включая три направления реального KafkaBackend с контролируемыми Admin futures. Checkstyle main/test и SpotBugs main/test — PASS. Дополнительно прошли старые ReplicationThrottleHelperTest, ReplicationThrottleConfigWaitTest, ExecutionConcurrencySummaryTest и recovery package.

Проверены partial write, сериализация, generation/stop fence, snapshot до записи, merge/wildcard lists, разные leader/follower rates, SET/DELETE, смена внешнего inherited default, nullable C и hard cap, сохранение чужой конфигурации, pending/cancel/network uncertainty и late write после промежуточного read-back старого значения.

Свидетельства: [сводка и hashes](C:/diplom/results/coordinated-v2/task08-2026-11-30/test-summary.json), [Gradle log](C:/diplom/results/coordinated-v2/task08-2026-11-30/gradle-test.log). Там же проверенные пять source/test файлов, XML и отчёты анализаторов.

```bash
java -classpath gradle/wrapper/gradle-wrapper.jar org.gradle.wrapper.GradleWrapperMain \
  :cruise-control:test --tests 'com.linkedin.kafka.cruisecontrol.executor.recovery.*Test' \
  --tests '*ReplicationThrottleHelperTest' --tests '*ReplicationThrottleConfigWaitTest' \
  --tests '*ExecutionConcurrencySummaryTest' -PmaxParallelForks=1 \
  --offline --no-daemon --max-workers=2 --console=plain
```

Проверка Java 17 выполнена в WSL-копии; hashes подтверждают совпадение с рабочей папкой. Реальный кластер не запускался. Task 9 подключает actor к admission, ручным setters, MinISR и всем путям завершения Executor.
