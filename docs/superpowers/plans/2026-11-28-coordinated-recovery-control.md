# Coordinated Recovery Control Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Добавить в существующий проект явно включаемый метод согласованного управления скоростью восстановления и допуском перемещений, затем проверить его на независимом пилоте и повторных сравнительных опытах.

**Architecture:** Один координатор внутри Cruise Control принимает быстрые решения по лимиту репликации `R` и более редкие решения по глобальному допуску задач `C`. Генератор предоставляет версионированные наблюдения и отделяет запросы после воздействия; медленные HTTP/Kafka-запросы выполняются вне потока решений. Существующие Runner, файловые результаты, UI, CLI, стенд и порядок по риску расширяются, старый режим сохраняется.

**Tech Stack:** Существующие Java 17, Gradle, Kafka 4.0.0, Cruise Control, Spring Boot 3.5.6, Jackson, HdrHistogram, Thymeleaf/Chart.js, Python/pytest/matplotlib, Docker Compose и WSL2. В платформе — JUnit 5/AssertJ, в Cruise Control — существующий JUnit 4 и EasyMock. Новая база данных и новый UI-фреймворк не нужны.

**Spec:** [Согласованное управление восстановлением](C:/diplom/docs/superpowers/specs/2026-11-28-coordinated-recovery-control-design.md).

## Global Constraints

Ниже дословно сохранены определяющие ограничения спецификации. Все задачи подчиняются им.

- «Старые конфигурации не должны незаметно переходить на новый алгоритм».
- «Постоянные ограничения Cruise Control на брокер и жёсткий предел кластера сохраняются».
- «Уменьшение `C` ниже `A` не отменяет активные задачи».
- «Два масштаба решений находятся внутри одного координатора».
- «Медленные запросы log-dir и метаданных не выполняются в потоке, рассчитывающем защитное решение».
- «Глобальное окно SLO продолжает учитывать все реальные завершения для оценки опыта».
- «Повтор того же snapshot/epoch не увеличивает счётчик благополучия и не разрешает новое действие».
- «В обычном поиске меняется только одна координата».
- «Контроллер не повышает скорость вопреки SLO только потому, что сработал счётчик отсутствия прогресса».
- «Одновременно выполняется не более одной записи управляющих параметров».
- «Внешнее изменение не затирается: журналируется утрата владения, новые действия прекращаются».
- «Очистка подтверждается до допуска следующего опыта; при невозможности её подтвердить следующий запуск блокируется».
- «Работа на существующем одном ПК / WSL без нового обязательного сервера или облачного сервиса».
- «Новые значения хранятся в версионированных файлах, без обязательной базы данных».
- «Создание веток и коммиты остаются за пользователем».

Дополнительно из согласованных решений: `R` положительный и применяется к участвующим брокерам, не является суммой трафика кластера; `C` — число задач перемещения, не потоков Kafka. При конфликте сохраняются `R_min` и `C_min>=1`. Issue #2359, отмена активных задач ради регулирования, автоматический нулевой throttle, управление пользовательским потоком и новый алгоритм риска не входят в работу.

План сам по себе не запускает длительную серию. Во время исполнения задачи с экспериментами выполняются в рамках отдельно порученного пользователем этапа. Нельзя запускать итоговую матрицу во время реализации первых задач.

## Область плана и порядок исполнения

Это один план, поскольку наблюдения, политика и исполнительный механизм образуют одну обратную связь. Их интерфейсы фиксируются до интеграции. Эксперименты используют уже работающий метод и имеют отдельные контрольные точки. Новые номера **Task 1–20 относятся к версии V2**, а не заменяют выполненные Task 1–15 прежнего плана.

```text
1 schema/config → 2 metrics contract → 3 request tracking → 4 epochs/barriers API
                         └─────────────────────────────────→ 5 async observations/progress
1 + 2 → 6 pure rate policy → 7 concurrency/conflict policy
1 + 2 → 8 actuator/ownership
5 + 6 + 7 + 8 → 9 executor/coordinator integration → 10 Runner protocol
1 + 4 + 10 → 11 common horizon / phase activation
11 → 12 quotas / fixtures / resource profiles
2 + 10 + 11 → 13 result analysis; 10 + 11 → 14 UI
9–14 → 15 technical acceptance → 16 actuator pilot → 17 frozen protocol
17 → 18 main campaign; 17 → 19 targeted checks / risk / ablations
18 + 19 → 20 final analysis and documentation
```

Выполнять по задачам, внутри задачи — по checkbox-пунктам. После каждой задачи: целевые тесты, краткий проверяемый результат и отчёт. Команд `git add`, `git commit`, создания/переключения веток в плане нет.

### Документация и исходные данные

Каждая задача создаёт `C:/diplom/docs/implementation/v2-task-NN-<slug>.md` с указанным ниже slug и обновляет `C:/diplom/docs/implementation/README.md`. Содержание: что изменено, команды проверки, фактические результаты, ограничения, ссылки на исходные данные. Не переписывать отчёты первой версии.

Сырые новые данные: `C:/diplom/results/coordinated-v2/<stage>/<run-id>/`. Протоколы и небольшие проверочные примеры: `C:/diplom/docs/experiments/coordinated-v2/`. Производные таблицы и графики: `C:/diplom/analysis/out/coordinated-v2/`. Не смешивать с прежними 36 опытами. Текущий `.gitignore` скрывает большую часть `docs`: это не мешает созданию файлов; принудительное добавление в Git автоматически не выполнять.

## Карта файлов и границы ответственности

Все пути в разделах задач абсолютные. В командах WSL Windows-каталогу `C:/diplom` соответствует `/mnt/c/diplom`.

| Каталог | Изменения и ответственность |
| --- | --- |
| `C:/diplom/experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/` | `RecoveryControlSpec`, `MeasurementSpec`, контракты наблюдений V2; старые records расширяются совместимо |
| `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/` | Учёт planned/submitted/completed, ожидающих запросов, bounded epochs, barrier и HTTP V2 |
| `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/` | Собственные DTO wire-контракта, чистая политика, async provider, coordinator, actuator/lease |
| `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/` | Подключение к admission/tasks, throttle, stock adjuster и остановке |
| `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/` | Предстартовая проверка, новый протокол, общий H, активация фаз, результаты |
| `C:/diplom/experiment-platform/experiment-runner/src/main/resources/` | Существующие страницы и графики `R/C/A`, состояния качества и причины решений |
| `C:/diplom/infrastructure/` | Явные квоты, параметризованные данные, раздельные сеть/диск, V2-приёмка и запуск |
| `C:/diplom/analysis/` | Отдельный вход новой серии, интервалы/исходы, парные сравнения и графики |

Не добавлять зависимость Cruise Control на Gradle-проект платформы. Общим является JSON-контракт и контрольные fixtures, а не внутренние классы. DTO Cruise Control живут в его пакете; nested records одного wire-документа допустимы, переносить весь проект в одну новую библиотеку не требуется.

## Правила тестирования и контрольные команды

Для каждого нового поведения сначала добавить тест и проверить ожидаемое падение, затем минимальную реализацию, затем PASS. Ошибка окружения, недоступный Gradle или падение несвязанной старой проверки не считаются ожидаемым RED. Тесты политики используют виртуальное время, не `Thread.sleep`.

Команды ниже предназначены для WSL с существующей Java 17. Это команды будущего исполнения плана, не отчёт о выполненных проверках.

```bash
cd /mnt/c/diplom/experiment-platform
./gradlew :common-model:test :load-generator:test :experiment-runner:test --no-daemon --max-workers=2
```

```bash
cd /mnt/c/diplom/cruise-control
./gradlew :cruise-control:test --tests '*Coordinated*' --no-daemon --max-workers=2
./gradlew :cruise-control:checkstyleMain :cruise-control:checkstyleTest --no-daemon --max-workers=2
```

```bash
cd /mnt/c/diplom
python3 -m pytest analysis/tests -q
python3 -m pytest infrastructure/tests/test_lab_resources.py infrastructure/tests/test_campaign_calibration_retry.py -q
```

Перед командами `./gradlew :common-model:...`, `:load-generator:...` и `:experiment-runner:...` переходить в `/mnt/c/diplom/experiment-platform`; перед `:cruise-control:...` — в `/mnt/c/diplom/cruise-control`. Python/Node-команды выполняются из `/mnt/c/diplom`. Не наследовать рабочий каталог другой задачи.

В кодовых фрагментах опущены только package/imports и стандартная Java-обвязка тестового класса. Названия новых production/test API определены в задаче, которая их вводит. Приведённые тестовые сценарии задают наблюдаемый результат, а не требуют дословного копирования всей реализации. Обычный checkbox — одна небольшая рабочая операция. Крупные блоки состояния разбирать по одному перечисленному переходу за цикл RED→implementation→PASS; не писать целиком конечный автомат до первой проверки. Реальный эксперимент неизбежно дольше2–5мин: запуск, проверка начала и получение результата — отдельные операции, длительность определяется замороженным сценарием.

## Task 1: Контракт schemaVersion 2 и нормализованные настройки

**Зависимости:** нет. **Отчёт:** `v2-task-01-control-contracts.md`.

**Files:**
- Create: `C:/diplom/experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/RecoveryControlSpec.java`.
- Create: `C:/diplom/experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/MeasurementSpec.java`.
- Modify: `C:/diplom/experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/ExperimentSpec.java`, `C:/diplom/experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/RecoverySpec.java`.
- Modify: `C:/diplom/experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/ExperimentSpecValidator.java`.
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/config/ExperimentSpecLoader.java`.
- Test: `C:/diplom/experiment-platform/common-model/src/test/java/ru/nsu/replicarecovery/model/RecoveryControlSpecTest.java`.
- Test: `C:/diplom/experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/config/ExperimentSpecLoaderTest.java`.

**Interfaces:**
- Consumes: существующие `SloSpec`, `RecoveryExecutionSpec`, `ExperimentSpecLoader.load(String)`.
- Produces: `RecoveryControlSpec.pilotDefaults(Mode)`, `RecoveryControlSpec.validate(int hardMax)`, `MeasurementSpec(Duration horizon, Duration cohortDrainTimeout, PhaseAnchor phaseAnchor, boolean noRecoveryControl)`; `PhaseAnchor.RECOVERY_STARTED`.
- `RecoverySpec.control()` и `ExperimentSpec.measurement()` — nullable только у schema 1; сохранить старые конструкторы через делегирование. JSON schema 1 не получает новые defaults и новый алгоритм.

- [x] **1. Добавить RED-тесты конфигурации.** Schema 1 из существующих fixtures даёт прежние defaults; schema 2 принимает пять режимов; противоречивые legacy/new-поля, отрицательные/нецелые C, NaN/Infinity, отсутствующая обязательная группа, неверные длительности отклоняются с путём поля. Один конкретный тест:

```java
@Test void initialConcurrencyCannotExceedHardLimit() {
  var control = RecoveryControlSpec.pilotDefaults(RecoveryControlSpec.Mode.COORDINATED);
  assertThatThrownBy(() -> control.validate(1))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("recovery.control.concurrency");
}
```

- [x] **2. Выполнить RED.** `cd /mnt/c/diplom/experiment-platform` → `./gradlew :common-model:test --tests '*RecoveryControlSpecTest'`. Ожидается отсутствие нового контракта/валидации, не ошибка сборочной среды.

- [x] **3. Ввести records и именованные группы.** Nested records находятся в `RecoveryControlSpec.java`; `Mode={COORDINATED,COORDINATED_RATE_ONLY,FIXED,STOCK,LEGACY_AIMD}`. Поля с явными единицами:

```java
public record RecoveryControlSpec(Mode mode, Throttle throttle, Concurrency concurrency,
    Observation observation, Reaction reaction, Progress progress) {
  public record Throttle(long initialBytesPerSecond, long minBytesPerSecond,
      long maxBytesPerSecond, long fallbackBytesPerSecond, long additiveStepBytesPerSecond,
      double startupMultiplier, double decreaseFactor,
      long maxIncreaseStepBytesPerSecond, long maxDecreaseStepBytesPerSecond) {}
  public record Concurrency(int initial, int min, int max, int step, Duration period,
      Duration probeWindow, int minProgressSamples, double minGainRatio,
      double maxOfferedRpsChangeRatio, double saturationRatio, int saturationSamples) {}
  public record Observation(Duration fastPeriod, Duration epoch, Duration sloWindow,
      long minSuccessfulSamples, long minEpochSamples, Duration maxSnapshotAge,
      int maxRetainedEpochs, int maxRetainedBarriers) {}
  public record Reaction(double healthyRatio, int healthyEpochs, Duration shortEwma,
      Duration longEwma, double trendRatio, int trendEpochs, int earlyErrorCount,
      int minErrorEpochCompletions, int newlyOverdueCount, Duration settleTime,
      Duration minIncreaseInterval, boolean startupEnabled, boolean earlySignalsEnabled) {}
  public record Progress(long minBytesPerSecond, Duration stalledFor) {}
}
```

`startupEnabled`/`earlySignalsEnabled` нужны для обязательных абляций; defaults true. `maxRetainedEpochs=64`, `maxRetainedBarriers=8` — технические bounded buffers; проверять достаточность retention относительно окна, журналировать overflow. Остальные pilot defaults строго из §9: R=1/1/4 МиБ/с, fallback=1, шаг +1, max increase/decrease=2, beta=.7; C=2/1/6, step=1, 15 с, 3 пробы, .10 gain/.20 RPS/.90 saturation/2 samples; периоды 2/2/15 с, 100/20 samples, age6 с; reaction=.85/2/4с/20с/1.25/2/3/20/3/4с/4с; progress=1 МиБ/с за20с. `MeasurementSpec` для пилота: H15мин, drain30с, anchorRECOVERY_STARTED. Drain согласовать с фактическим delivery timeout, не превышать его.

- [x] **4. Развести разбор schema 1/2 до defaults.** В schema 2 требовать группы `control`, нормализовать отсутствующие разрешённые поля внутри них; сохранить обязательные risk/execution-поля. До заполнения defaults проверять присутствие противоречащих legacy-ключей, иначе детектор не отличит пользовательское поле от старого default. Конвертировать MiB только на границе совместимости, новый контракт хранит bytes/s.

```java
if (schemaVersion == 1) {
  applyLegacyDefaults(root);
} else if (schemaVersion == 2) {
  rejectConflictingControlFields(root);
  applyCoordinatedDefaults(root);
} else {
  throw new IllegalArgumentException("schemaVersion must be integer 1 or 2");
}
```

Названные private-методы вводятся здесь внутри `ExperimentSpecLoader`; первый — прежний `applyDefaults` без изменения семантики. Проверить ordered bounds, finite ratios, short<long EWMA, positive times, целый C≤hardMax, fallback в диапазоне, probe samples>=3, step=1 для V2. Для RATE_ONLY нормализовать `concurrency.min=initial=max=C_fixed`: так даже общий stale fallback к C_min не меняет его фиксированное C. Жёсткий внешний максимум стенда остаётся общим с COORDINATED; отличие разрешённых действий — смысл абляции. Отвергать явно заданные противоречащие границы RATE_ONLY, не исправлять их молча.

- [x] **5. Выполнить PASS и записать контракт.** `./gradlew :common-model:test :experiment-runner:test --tests '*ExperimentSpecLoaderTest' --tests '*RecoveryControlSpecTest'`. Затем весь `:common-model:test`. В отчёте сохранить полный нормализованный пример schema2 и список отклоняемых сочетаний. Результат: конфиг читается и проверяется без включения нового метода.

## Task 2: Wire-контракт наблюдений, действий и времени V2

**Зависимости:** Task1. **Отчёт:** `v2-task-02-observation-protocol.md`.

**Files:**
- Create: `C:/diplom/experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/ObservationSnapshotV2.java`.
- Create: `C:/diplom/experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/ObservationBarrier.java`.
- Create: `C:/diplom/experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/ControlStatusV2.java`.
- Create: `C:/diplom/docs/experiments/coordinated-v2/protocol.md`.
- Create: `C:/diplom/experiment-platform/common-model/src/test/resources/coordinated-v2/protocol.json`.
- Test: `C:/diplom/experiment-platform/common-model/src/test/java/ru/nsu/replicarecovery/model/ObservationProtocolTest.java`.

**Interfaces:**
- Consumes: Task1 `RecoveryControlSpec`, существующий `ControlSettingsSnapshot` с расширенным `RecoverySpec`.
- Produces: records ниже; JSON fixture читают обе сборки. `ControlStatusV2` — переносимый status DTO; локальные классы политики CC вводятся в Task6.

- [x] **1. Написать round-trip RED-тест.** JSON → DTO → JSON сохраняет absent p99 как null и измеренность прогресса; повторные sequence не превращаются в новые. Создать fixture с одной cohort, двумя epochs, 100 завершениями/97 успехами/3 ошибками и generation7. В тесте проверить:

```java
assertThat(snapshot.schemaVersion()).isEqualTo(2);
assertThat(snapshot.slo().completed()).isEqualTo(100);
assertThat(snapshot.slo().successful()).isEqualTo(97);
assertThat(snapshot.slo().errors()).isEqualTo(3);
assertThat(snapshot.barrier().actionGeneration()).isEqualTo(7);
```

`snapshot` загружается из указанного fixture Jackson mapper с JavaTimeModule; DTO ещё нет. RED: `./gradlew :common-model:test --tests '*ObservationProtocolTest'`.

- [x] **2. Создать snapshot и nested aggregates с неизменяемыми коллекциями.**

```java
public record ObservationBarrier(String loadSessionId, String sourceInstanceId,
    long actionGeneration, long plannedAfterElapsedNanos, Instant capturedAt) {}

public record ObservationSnapshotV2(int schemaVersion, String loadSessionId,
    String sourceInstanceId, long snapshotSequence, Instant generatedAt,
    long sourceElapsedNanos, String controlHash, ControlSettingsSnapshot controlSettings,
    Aggregates slo, List<Epoch> epochs, Rates rates, Pending pending,
    ObservationBarrier barrier, Aggregates postBarrierSlo, List<Epoch> postBarrierEpochs,
    Map<String, Double> producerDiagnostics) {
  public record Aggregates(long completed, long successful, long errors, Double p50Ms,
      Double p95Ms, Double p99Ms, Double meanSuccessfulMs, Map<String, Long> errorsByType) {}
  public record Epoch(long sequence, long startElapsedNanos, long endElapsedNanos,
      Aggregates aggregates, long newlyOverdue) {}
  public record Rates(long planned, long actuallySubmitted, long completed, long successful,
      double offeredRps, double submittedRps, double completedRps, double successfulRps) {}
  public record Pending(long count, Long oldestAgeNanos) {}
}
```

`slo` и `postBarrierSlo` относятся к последнему rolling окну 15с, не к накопленному всему опыту. Достаточность выводится из successful count/window coverage; не кодировать пустое как здоровое. Контракт epochs хранит закрытые неперекрывающиеся интервалы. Для каждого числа задаются смысл/единицы/nullable в protocol.md; p99/mean отсутствуют при нуле успехов. `errors<=completed`, `successful+errors=completed`, finite значения, ordered boundaries обязательны.

- [x] **3. Зафиксировать статус и событие действия.** В `ControlStatusV2.java` nested enums `Phase`, `AdmissionState`, `ActionStatus`, `Coordinate`; nested records `Limits(long rateBytesPerSecond,int concurrency)`, `Progress(Long remainingBytes,Double netBytesPerSecond,boolean measured,long sampledElapsedNanos,String taskGroupId)`. Точная сигнатура события:

```java
public record Action(String executionId, long decisionNumber, long actionGeneration,
    Coordinate coordinate, Limits before, Limits target, String reason, ActionStatus status,
    long decidedElapsedNanos, Long applyStartedElapsedNanos, Long confirmedElapsedNanos,
    ObservationBarrier barrier, Map<Integer, String> brokerStatuses) {}
```

Сам status: version2, executionId, phase, admissionState, requested Limits, applied nullable Limits, activeMovements, pendingMovements, lastAction, progress, qualityFlags, warnings. Несогласованный частичный R не заполнять фиктивным единым applied. Enum ActionStatus — REQUESTED/APPLYING/CONFIRMED/PARTIAL/FAILED/SUPERSEDED; Coordinate — NONE/RATE/CONCURRENCY/FALLBACK/STOP; Phase и AdmissionState — точные значения §10 спеки.

```json
{"coordinate":"RATE","status":"PARTIAL","brokerStatuses":{"1":"CONFIRMED","2":"UNKNOWN"}}
```

UTC нужен для журналов, local elapsed — для длительности внутри одного процесса. В wire нельзя вычислять `coordinatorNanos-sourceNanos`.

- [x] **4. Описать привязку конфигурации к сессии.** `controlHash` — SHA-256 канонического JSON `{slo,control}`: sorted object keys, UTF-8, durations ISO-8601, конечные числа, без generatedAt. Полный hash эксперимента сохраняется отдельно. До работы CC проверяет ожидаемые session/hash, парсит настройки и фиксирует их на execution. Совпадения строки hash без проверки payload недостаточно. JSON fixture снабдить независимо рассчитанным ожидаемым hash.

- [x] **5. PASS.** `./gradlew :common-model:test --tests '*ObservationProtocolTest'`. Проверить fixtures с null p99/all-errors, absent diagnostic и partial action. Protocol.md становится спецификацией HTTP для Task4/5/10; старый endpoint/DTO не заменяется.

## Task 3: Плановое время, pending-запросы и сырой журнал

**Зависимости:** Task2. **Отчёт:** `v2-task-03-request-observations.md`.

**Files:**
- Modify: `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/core/OpenLoopLoadEngine.java`.
- Modify: `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/metrics/RequestObservation.java`.
- Create: `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/metrics/PendingRequestTracker.java`.
- Modify: `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/storage/RawRequestLog.java`.
- Test: `C:/diplom/experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/metrics/PendingRequestTrackerTest.java`.
- Modify tests: `C:/diplom/experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/core/OpenLoopLoadEngineTest.java`, `C:/diplom/experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/storage/RawRequestLogTest.java`.

**Interfaces:**
- Consumes: существующие `RateSchedule.deadlineNanos(long)`, injected `LongSupplier nanoTime`.
- Produces: `PendingRequestTracker.planned(long sequence,long plannedNanos)`, `submitted(long sequence,long submittedNanos)`, `complete(long sequence)`, `sample(long nowNanos,long plannedAfterNanos,long targetAgeNanos)` → nested `Sample(long count,Long oldestAgeNanos,long newlyOverdue)`.
- `RequestObservation` расширяется `plannedElapsedNanos`, nullable `submittedElapsedNanos`, `completedElapsedNanos`, `loadSessionId`, `sourceInstanceId`; сохранить старый конструктор для V1 и старые CSV-колонки.

- [x] **1. RED на ожидание без callback и однократное пересечение.**

```java
@Test void pendingCrossingDoesNotNeedCompletionOrRepeat() {
  var tracker = new PendingRequestTracker();
  tracker.planned(1, 1_000_000_000L);
  tracker.submitted(1, 1_100_000_000L);
  assertThat(tracker.sample(4_000_000_000L, 0, 2_500_000_000L).newlyOverdue()).isEqualTo(1);
  assertThat(tracker.sample(5_000_000_000L, 0, 2_500_000_000L).newlyOverdue()).isZero();
  tracker.complete(1);
  assertThat(tracker.sample(6_000_000_000L, 0, 2_500_000_000L).count()).isZero();
}
```

Запустить `./gradlew :load-generator:test --tests '*PendingRequestTrackerTest'`; ожидается RED нового класса. Дополнительно запрос planned1с/submitted10с не проходит barrier5с.

- [x] **2. Добавить tracker в engine.** Pending регистрируется по исходному deadline, actual submission отдельно; callback записывает completed elapsed и удаляет pending ровно один раз. Предусмотреть атомарность sample/complete и отделить crossed-for-current-barrier от pending entries, иначе новый barrier повторно посчитает старый запрос.

```java
long latencyMicros = Math.max(0, completedElapsedNanos - plannedElapsedNanos) / 1_000;
boolean eligibleForBarrier = plannedElapsedNanos > barrier.plannedAfterElapsedNanos();
```

Не менять open-loop на ожидание подтверждений. Planned count вычисляется по расписанию и текущему elapsed, а не только по уже дошедшим до send запросам; submitted count означает реальную попытку вызова send, synchronous throw становится завершением с ошибкой. Это позволяет видеть отставание самого генератора.

- [x] **3. Расширить CSV с явной версией строки.** Сохранить первые шесть legacy-колонок; добавить schemaVersion, session/source, planned/submitted/completed elapsed и outcome. Рядом сохранять planned sequence ranges/число плановых отправок по временным markers: запросы, которые из-за scheduling backlog не дошли до send доH, должны восстанавливаться из schedule+seed/counters и не исчезать из planned-in-H знаменателя. Не обязательно создавать отдельный in-memory объект на каждый такой запрос. Вне доставки сообщения не называть локальный drain timeout доказанной потерей данных. Запоздалый callback после уже зафиксированного unknown не создаёт второй completion; отдельное уточняющее событие допустимо с тем же sequence.

- [x] **4. Проверить drain и bounded storage.** V2 разрешает configured drain до delivery timeout30с; прежний engine сейчас ограничивает drain10с — сохранить10с для V1, передать отдельную V2-настройку. Записывать на диск completed и не хранить весь опыт в памяти. После очистки pending пуст, после незавершённой очистки новый start запрещён.

- [x] **5. PASS и регрессия.** `./gradlew :load-generator:test --tests '*PendingRequestTrackerTest' --tests '*OpenLoopLoadEngineTest' --tests '*RawRequestLogTest'`. Включить duplicate callback, synchronous failure, позднюю отправку, коррекцию UTC при неизменном nanoTime и исчерпание drain. Результат: видно накопление ожидания до завершения запросов, latency по-прежнему от planned time.

## Task 4: Epochs, rolling SLO, barriers и HTTP генератора

**Зависимости:** Tasks1–3. **Отчёт:** `v2-task-04-epochs-and-barriers.md`.

**Files:**
- Create: `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/metrics/ObservationAccumulator.java`.
- Modify: `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/metrics/LoadMetricsService.java`, `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/web/LoadController.java`.
- Modify: `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/web/LoadStartRequest.java`.
- Test: `C:/diplom/experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/metrics/ObservationAccumulatorTest.java`.
- Modify tests: `C:/diplom/experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/web/LoadControllerTest.java`, `C:/diplom/experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/metrics/LoadLifecycleRaceTest.java`.

**Interfaces:**
- Consumes: Task3 observations/pending, Task1 settings, Task2 DTO.
- Produces: `ObservationAccumulator.record(RequestObservation)`, `captureBarrier(long generation,long nowElapsedNanos,Instant now)` → `ObservationBarrier`, `snapshot(long nowElapsedNanos,Instant now)` → `ObservationSnapshotV2`.
- HTTP: `GET /api/load/v2/metrics/current`; `POST /api/load/v2/barriers` body `{loadSessionId,sourceInstanceId,actionGeneration}` → barrier; V1 `/metrics/current` остаётся прежним.

- [x] **1. RED-тест cohort по planned time.** Конструктор accumulator принимает session/source/settings/pending/clock; использовать UUID-строки из protocol fixture. Записать два завершения после capture, но planned первого раньше barrier, второго позже. Проверить global count2, postBarrier count1. Повтор capture одного generation возвращает ту же barrier; меньший generation —409; чужая сессия —409.

```java
assertThat(snapshot.slo().completed()).isEqualTo(2);
assertThat(snapshot.postBarrierSlo().completed()).isEqualTo(1);
assertThat(snapshot.barrier().actionGeneration()).isEqualTo(7);
```

RED: `./gradlew :load-generator:test --tests '*ObservationAccumulatorTest'`.

- [x] **2. Реализовать один источник времени.** Внутри session хранить startedNano и вычислять sourceElapsed. На закрытии каждого2с epoch увеличивать epochSequence, при публикации — snapshotSequence. HTTP GET возвращает cache без инкремента: новый HTTP-ответ сам по себе не новое наблюдение. Самpler1с допустим, epoch закрывается только по собственным границам. Сохранять нулевые epochs как недостаточные, не здоровые.

```java
double errorRate = completed == 0 ? Double.NaN : (double) errors / completed;
Double p99 = successful == 0 ? null : histogram.getValueAtPercentile(99) / 1_000.0;
```

Wire JSON не сериализует NaN: errorRate отсутствует/выводится из counters. Этот локальный расчёт не добавляет NaN в DTO. Среднее и процентили — только успешные; ошибки — все завершения. Использовать HdrHistogram и bounded буфер текущего rolling окна; утраченные из-за overflow наблюдения отмечать как неполные, не разрешать рост.

- [x] **3. Реализовать barrier атомарно с pending/record.** Capture берёт source elapsed под тем же согласованным lock, что классификация observations. Строго `planned > barrier`; later submission старого planned не подходит. Сбрасываются разрешающие cohort counters, глобальное окно остаётся. После restart sourceInstanceId новый, loadSessionId — новый для нового запуска.

- [x] **4. Добавить REST и raw V2 snapshots.** Валидация версии/сессии/generation,400 некорректному запросу,409 конфликту. Epoch tail64/barrier tail8, актуальная barrier не вытесняется без смены generation; законченные snapshots писать JSONL, не в бесконечный history list. Старый `LoadMetricsService.history()` в V2 отдаёт bounded tail, полный архив доступен как файл; V1-контракт не ломать.

- [x] **5. PASS и инварианты.** `./gradlew :load-generator:test --tests '*ObservationAccumulatorTest' --tests '*LoadControllerTest' --tests '*LoadLifecycleRaceTest'`. Проверить all errors/p99null, p99100 successes, несколько пропущенных epochs, запись после barrier старого pending, ограничение64/8, simultaneous stop/capture и корректность global окна независимо от cohort. Результат: настоящий источник обратной связи V2 без изменения старого API.

## Task 5: Асинхронные наблюдения и независимый сбор прогресса

**Зависимости:** Tasks1–4. **Отчёт:** `v2-task-05-async-observation-provider.md`.

**Files:**
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedSettings.java`.
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedObservation.java`.
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryObservationProvider.java`.
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/AsyncRecoveryObservationProvider.java`.
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/AsyncRecoveryProgressSampler.java`.
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryResourceSampler.java`.
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/AsyncRecoveryJsonClient.java` (общий bounded HTTP transport). Старый `RecoveryProgressSampler.java` не меняется: V2 использует detached descriptors нового sampler, V1 сохраняет прежний путь.
- Test: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/AsyncRecoveryObservationProviderTest.java`, `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/AsyncRecoveryProgressSamplerTest.java`.

**Interfaces:**
- Consumes: JSON Task2/4, существующий sampler Kafka Admin.
- Produces: `CoordinatedSettings.parse(JsonNode controlSettings)` с полями/валидацией Task1; `CoordinatedObservation.parse(JsonNode)` с nested DTO wire Task2. Отдельной новой политики в этих классах нет.
- `RecoveryObservationProvider extends AutoCloseable`: `start()`, `latest()` → `CachedObservation`, `captureBarrier(String sessionId,String sourceId,long generation)` → `CompletableFuture<CoordinatedObservation.Barrier>`; `CachedObservation` — nested record `(CoordinatedObservation value,long receivedNanos,long advancedNanos,boolean newSequence,String problem,long sourceGeneration)`. Локальное поколение сохраняет факт reset после следующих свежих ответов; короткий конструктор совместим с исходной сигнатурой.
- `AsyncRecoveryProgressSampler.start()`, `latest()` → nested `ProgressSnapshot(Long remainingBytes,Double netBytesPerSecond,boolean measured,long sampledNanos,String taskGroupId,int active,int pending)`, `close()`. Thread-safe immutable task snapshots публикует Executor.
- `RecoveryResourceSampler.start()`, `latest()` → nested `ResourceEvidence(List<ResourceSample> samples,boolean complete,long sourceGeneration)`, `close()`; `ResourceSample(int brokerId,String kind,Double utilizationRatio,String capacitySource,long sequence,long receivedNanos,boolean measured)`. Это optional diagnostics input, не источник SLO. Короткий конструктор evidence сохранён; поколение позволяет заметить пропущенную смену источника.

- [x] **1. RED на старый cache и медленный I/O.** HTTP200 с неизменным sequence в течение7с не обновляет advancedNanos; после6с наблюдение stale. Заблокировать HTTP/Kafka через latch и доказать, что `latest()` возвращает cache сразу без ожидания latch. Использовать существующий локальный тестовый HTTP-server из `HttpSloMetricsProviderTest`, injected Kafka futures/time.

```java
long ageNanos = nowNanos - cached.advancedNanos();
assertTrue(ageNanos > Duration.ofSeconds(6).toNanos());
assertEquals(previous.snapshotSequence(), cached.value().snapshotSequence());
```

RED: `cd /mnt/c/diplom/cruise-control` → `./gradlew :cruise-control:test --tests '*AsyncRecovery*Test'`.

- [x] **2. Реализовать bounded async fetching.** Один незавершённый HTTP fetch, ограниченный request timeout; публикация через AtomicReference. `latest()` не выполняет I/O и не захватывает lock долгого fetch. Новая seq обновляет freshness только после проверки session/source, возраста source elapsed и monotonic boundaries. При regression/session restart вернуть explicit reset, не считать его здоровым продолжением. Первый missed expected update блокирует рост, age>6с включает stale в политике. Heartbeat с пустым, но новым epoch — свежий, статистически недостаточный.

```java
if (sameSession && next.snapshotSequence() > previous.snapshotSequence()) {
  cache.set(new CachedObservation(next, receivedNanos, receivedNanos, true, null));
}
```

При sequence regression не удерживать старую сессию бесконечно: записать reset, аннулировать cohort/EWMA-разрешения, пройти OBSERVING заново. Неподходящий controlHash прекращает управление, не подменяет настройки текущего execution.

- [x] **3. Разнести прогресс и защитный цикл.** Старый sampler вызывается из отдельного scheduled worker, стартовый период2с на пилоте; timeout5с не блокирует policy. Сумма B включает PENDING; замена оценочного B измеренным помечает discontinuity. `P=(B_previous-B_current)/elapsed` вычислять только для совместимых измеренных проб и одного taskGroupId; при увеличении B сохранять signed/zero diagnostic, не объявлять положительный прогресс. Изменение планов/завершение прежней группы учитывается метаданными, новая задача вследствие пробы C сама по себе probe не инвалидирует.

- [x] **4. Подключить optional diagnostics и проверить bounded lifecycle.** `RecoveryResourceSampler` асинхронно читает конфигурируемый endpoint Runner, введённый Task10; до его подключения выдаёт unknown. Сохраняет source sequence/age/capacitySource, duplicate response не даёт вторую пробу насыщения. CPU имеет denominator CPUquota, network/disk — подтверждённый calibration profile; без него ratio=null. Нельзя использовать агрегированный host CPU percent как долю выделенной broker ёмкости. Diagnostics fetch не блокирует SLO-tick и не включает METRICS_STALE при своей недоступности.

Скопировать protocol fixture Task2 в test resources CC или читать его из абсолютного расположения `C:/diplom/experiment-platform/common-model/src/test/resources/coordinated-v2/protocol.json` (в WSL `/mnt/c/diplom/...`) только в тестах; production не зависит от платформы. Закрытие отменяет futures и scheduler с deadline, callback старого provider не публикует данные новой сессии. Старый HttpSloMetricsProvider V1 остаётся нетронутым.

- [x] **5. PASS.** Целевые `*AsyncRecovery*Test`, старые `*HttpSloMetricsProviderTest` и `*RecoveryProgressSamplerTest`. Проверить missing CPU без утраты SLO, измеренный/оценочный остаток, unknown progress, повтор HTTP200, source restart и close во время fetch. Результат: расчёт может пользоваться snapshot независимо от длительности внешних запросов.

## Task 6: Чистая политика быстрого управления скоростью

**Зависимости:** Tasks1/2/5. **Отчёт:** `v2-task-06-rate-policy.md`.

**Files:**
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedPolicyModel.java`.
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedRecoveryPolicy.java`.
- Create: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedPolicyHarness.java`.
- Test: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedRatePolicyTest.java`.

**Interfaces:**
- Consumes: validated `CoordinatedSettings`, immutable `CoordinatedObservation`, measured progress Task5.
- Produces: `CoordinatedRecoveryPolicy.evaluate(Input input, State state)` → `Transition(State state, Decision decision)`; все перечисленные типы nested в `CoordinatedPolicyModel`.
- `Input`: nowNanos, settings, observation cache, progress snapshot, ResourceEvidence из Task5, applied limits, active/pending, nested `Safety(boolean stopRequested,boolean ownershipValid,boolean minIsrStop,Integer admissionCeiling)`, actionInFlight и последний action/barrier. `State`: phase, admissionState, startupExited, healthy/trend streaks, EWMA values/timestamps, consumed source/session/epoch, latest generation/barrier, last confirmed/increase/C times, progress state; поля Probe добавляет Task7, до него их в State нет. `Decision`: coordinate(NONE/RATE/CONCURRENCY/FALLBACK/STOP), target limits, reason, phase, qualityFlags, evidence sequence/generation. Решение ничего само не применяет. В этом файле определить также локальные `Limits`, `Phase`, `AdmissionState`, `ActionStatus` и `Action` с теми же полями/enum-значениями, что wire Task2; mapping выполняется на границе status, не через зависимость на common-model. Временные nullable поля Action остаются null до своего события, не равны0.
- Package-private численные функции: `startupRate(long current,long max,long maxStep,double multiplier)`, `decreasedRate(long current,long min,long maxStep,double beta)`, `updateEwma(double previous,double sample,long deltaNanos,long tauNanos)`.
- Test harness оборачивает реальные Input/State, не реализует вторую политику: `pilot()`, `rate(long bytes)`, `advanceMillis(long)`, `freshEpoch(long sequence,double p99Ms,long successes,long errors,long newlyOverdue)`, `confirmDecision()`, `tick()` → Decision. Методы возвращают harness для цепочки, кроме tick/confirmDecision(void).

- [x] **1. RED на границы и независимость защиты от паузы роста.**

```java
@Test public void testStartupAndBackoffBounds() {
  long mib = 1024L * 1024;
  assertEquals(2 * mib, CoordinatedRecoveryPolicy.startupRate(mib, 4*mib, 2*mib, 2));
  assertEquals(4 * mib, CoordinatedRecoveryPolicy.startupRate(3*mib, 4*mib, 2*mib, 2));
  assertEquals(7*mib/5, CoordinatedRecoveryPolicy.decreasedRate(2*mib, mib, 2*mib, .7));
}
```

Округление вниз до целого byte/s, затем clamp; выражение `7*mib/5` совпадает с floor(2*mib*.7). Добавить последовательность: подтверждённый рост → через2с три новых overdue post-barrier → уменьшение R, хотя4с пауза повышения не истекла. RED: `./gradlew :cruise-control:test --tests '*CoordinatedRatePolicyTest'`.

- [x] **2. Реализовать численные части и EWMA с elapsed.**

```java
double alpha = -Math.expm1(-(double) deltaNanos / tauNanos);
double next = previous + alpha * (sample - previous);
long lowered = Math.max(min, Math.max(current - maxStep, (long) Math.floor(current * beta)));
```

Инициализация long EWMA — warm-up; пустой epoch не добавляет ноль. Стрики увеличиваются только на новом пригодном epoch; trend требует20 успехов и два epochs с отношением>1.25. Новые errors требуют>=3 и>3% при>=20 завершениях, overdue>=3 не требует callback. Поддержать ablation `earlySignalsEnabled=false`, сохраняя SLO-защиту.

- [x] **3. Реализовать OBSERVING/STARTUP/TRACKING/BACKING_OFF/EVALUATING_ACTION.** Два новых healthy epochs,100 успешных в rolling окне и оба SLO≤.85 порога нужны для роста. При любой новой защитной причине рост прекращается, STARTUP больше не возвращается в этом execution. После confirm нужны минимум4с и пригодная новая cohort; новое тяжёлое наблюдение может разрешить защиту раньше ordinary settle. При pending=0/незавершённой работы нет рост запрещён.

```java
boolean canGrow = newHealthyEpochs >= settings.reaction().healthyEpochs()
    && adequateSloWindow && bothSlosHaveHeadroom && settled && unfinishedWork;
```

`adequateSloWindow`, `bothSlosHaveHeadroom`, `settled`, `unfinishedWork` — локальные boolean результата проверок Input, не новые внешние сервисы.

- [x] **4. Отделить первичное окно и повторные действия.** Полное окно может разрешить первое снижение. После confirm/bаrrier та же старая ошибка и те же sequence не разрешают очередной beta-step. EWMA-оценки сохраняются, streaks сбрасываются; здоровая глобальная метрика без новой cohort не разрешает рост. Протестировать null p99/all errors и различие20 total versus20 successful.

- [x] **5. PASS и performance-check без I/O.** `./gradlew :cruise-control:test --tests '*CoordinatedRatePolicyTest' --tests '*AimdThrottleControlPolicyTest'`. После прогрева на целевом ПК измерить распределение длительностей10тыс evaluate; типовые входы должны укладываться100мс. Не превращать единичный wall-clock замер в хрупкий обязательный CI-тест. Результат: новая rate-only логика доказуема без Kafka, legacy AIMD не изменён.

## Task 7: Допуск C, полезность проб, конфликт и stale

**Зависимости:** Task6. **Отчёт:** `v2-task-07-coordinated-policy.md`.

**Files:**
- Modify: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedPolicyModel.java`, `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedRecoveryPolicy.java`.
- Modify: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedPolicyHarness.java`.
- Test: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedConcurrencyPolicyTest.java`, `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedFailurePolicyTest.java`.

**Interfaces:**
- Consumes/produces: Task6 evaluate/Transition. Добавляет nested `Probe(previousC,targetC,startedNanos,baselineMedian,baselineOfferedRps,taskGroupId,outcome)` и `ProbeOutcome={RUNNING,USEFUL,NO_GAIN,DEGRADED,INCOMPARABLE,SUPERSEDED}`. C — int, admissionState отдельно от phase.
- Test harness добавляет `concurrency(int)`, `activeAndPending(int,int)`, `progressSamples(List<Double>,boolean measured,String taskGroupId)`, `offeredRps(double)`, `snapshotAgeMillis(long)`, `missingUpdate(boolean)`, `safetyStop(boolean)`; каждый метод меняет только соответствующее поле Input.

- [x] **1. RED на DRAINING и конфликт.** При Rmin/Cmin/A3 новая достаточная плохая cohort даёт DRAINING, без CONSTRAINT_CONFLICT. После естественного A1 и нового подтверждения плохого SLO — CONSTRAINT_CONFLICT, R/C остаются положительными. При Rmin/C3 и истёкших15с — C2, не отмена задач.

```java
assertEquals(AdmissionState.DRAINING_TO_LIMIT, transition.state().admissionState());
assertNotEquals(Phase.CONSTRAINT_CONFLICT, transition.state().phase());
```

`transition` получен evaluate через harness Task6. RED: `./gradlew :cruise-control:test --tests '*CoordinatedConcurrencyPolicyTest' --tests '*CoordinatedFailurePolicyTest'`.

- [x] **2. Реализовать C-1 после исчерпания R.** Новое нарушение сначала снижает R. C уменьшается на1 только при Rmin, оценённом эффекте, новой пригодной cohort и elapsed>=15с. При Cmin не выдавать фиктивное действие. RATE_ONLY не меняет C: его min=initial=max по контракту Task1. При stale общий fallback к его Cmin оставляет тот же фиксированный допуск, R переходит fallback.

- [x] **3. Реализовать ограниченную C+1 probe.** Нужны healthy, активные на текущем C, pending, Rmax либо отсутствие полезного эффекта предыдущего R-роста. Known saturation>=.90 дважды с валидной ёмкостью запрещает probe; unknown сохраняется как unknown. Во время оценки R удерживается; новая тяжёлая причина имеет приоритет, снижает R и помечает probe SUPERSEDED.

```java
double before = median(measuredBefore);
double after = median(measuredAfter);
boolean useful = before > 0 && after >= before * (1 + minGainRatio);
```

`median(List<Double>)` — чистый private helper здесь; минимум3 измеренных до/после за15с, достаточность обязательно. При before=0 gainRatio не определён: не объявлять USEFUL только по делению на ноль, фиксировать INCOMPARABLE и оценивать отсутствие прогресса отдельно. Изменение offeredRps>20%, завершение прежних задач, источник/план/качество B инвалидируют; новый admission вследствие самой probe — не инвалидирует. Нет пользы/несопоставимо — вернуть прежний C и не повторять до изменения условий +двух пригодных окон.

Уточнение реализации: при наличии минимум трёх совместимых измеренных проб до R-роста после confirm обычный следующий рост ждёт три новые пробы и settle. Ожидание ограничено probeWindow (пилот 15 с; при sampler 2 с обычно около 6 с). Защитные действия не ждут. Без baseline ожидание не вводится; по deadline/несопоставимости эффект остаётся unknown, а не NO_GAIN. Это даёт проверить эффект R перед выбором C ниже Rmax.

- [x] **4. Реализовать stale/прогресс/приоритеты.** Первый miss блокирует рост; возраст>6с → fallback Rmin/Cmin, один action с двумя координатами и reasonMETRICS_STALE. Выход — стабильная сессия,2новых пригодных epochs и достаточное окно через OBSERVING/TRACKING. PROGRESS_STALLED только по измеренным совместимым пробам20с ниже1МиБ/с; не увеличивать R вопреки плохому SLO. Stop/MinISR stop важнее stale, unknown ownership важнее обычной политики.

- [x] **5. PASS с таблицей сценариев.** Проверить useful gain10%/ровно20% и>20%RPS, insufficient samples, unknown CPU, measured→estimated, duplicate obs, all-errors, новый source, timeout barrier, stale recovery и конфликт при A>C. `./gradlew :cruise-control:test --tests '*Coordinated*PolicyTest'`. Результат: весь конечный автомат проверен без настоящих брокеров; гарантий фактического прогресса при Rmin нет.

## Task 8: Сериализованный actuator, владение и read-back

**Зависимости:** Tasks1/2/5/7. **Отчёт:** `v2-task-08-actuator-and-ownership.md`.

**Files:**
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryActuator.java`, `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryControlLease.java`.
- Verify unchanged legacy: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/ReplicationThrottleHelper.java`. V2 использует отдельный Admin backend с provenance/read-back; V1 helper не присваивает себе V2 cleanup.
- Modify: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/concurrency/ExecutionConcurrencyManager.java`.
- Test: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryActuatorTest.java`, `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryControlLeaseTest.java`.
- Verify unchanged legacy tests: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/ReplicationThrottleConfigWaitTest.java` и `ReplicationThrottleHelperTest.java`.

**Interfaces:**
- Consumes: Decision Task6/7; существующие helper и concurrencyManager.
- Produces: `RecoveryActuator.apply(ActionCommand)` → `CompletableFuture<ActionResult>`, `readBack()` → `CompletableFuture<AppliedSnapshot>`, `restore(RecoveryControlLease)` → future; `close()`.
- Nested records: `ActionCommand(String executionId,long generation,Coordinate coordinate,Limits target)`, `ActionResult(ActionStatus status,Map<Integer,String> perBroker,Limits confirmedLimits,Long confirmedNanos,String error)`, `AppliedSnapshot(Map<Integer,Long> perBrokerRates,Integer globalC,Map<String,Boolean> adjusterFlags)`. `RecoveryControlLease` хранит execution token, original values, lastOwned values, generation, closed. Types координат/лимитов/статусов из Task6.

- [x] **1. RED на partial/unknown и позднюю запись.** Через controllable Kafka futures подтвердить брокер1, timeout брокер2. Ожидаются PARTIAL и per-broker status; confirmedLimits=null для единого R. До read-back нельзя отправить конкурирующую запись. После STOPPING старый command не изменяет настройки, даже если callback пришёл позже. RED: `./gradlew :cruise-control:test --tests '*RecoveryActuatorTest' --tests '*RecoveryControlLeaseTest'`.

```java
assertEquals(ActionStatus.PARTIAL, result.status());
assertNull(result.confirmedLimits());
assertEquals(1, maxConcurrentWrites.get());
```

`maxConcurrentWrites` — AtomicInteger тестового fake backend: увеличивается перед controlled future, уменьшается по completion, хранит максимум отдельным accumulator. Это проверка одного writer, не рабочего трафика.

- [x] **2. Реализовать один writer и поколение.** Одна очередь действий, максимум одно in-flight. Pending growth заменяется новой защитой; in-flight неизвестное сначала read-back. Перед записью и повтором проверить lease/execution/generation. При закрытом lease команда возвращает SUPERSEDED, не пишет. Подтверждение API, barrier и observed effect — разные события.

```java
if (lease.closed() || !lease.executionId().equals(command.executionId())
    || command.generation() < lease.generation()) {
  return CompletableFuture.completedFuture(ActionResult.superseded(command));
}
```

`ActionResult.superseded(ActionCommand)` — factory в этом файле. Ограниченные retry: initial+2, каждое после read-back; backoff250/500мс — технический default, сохранить в manifest. Если Kafka timeout, не считать значение старым/новым без факта. Неразрешимое состояние → CONTROL_ERROR.

- [x] **3. Применить C к существующему global admission.** Ввести positive validation в `setClusterInterBrokerPartitionMovementConcurrency(Integer)` для нового setter path. Сохранять исходную nullable-семантику stock reset. Применять C≤hardMax, не повышать статические per-broker caps. При C<A ограничивается следующий выбор задач, активные не отменяются. Не менять `num.replica.fetchers`.

- [x] **4. Сохранить и восстановить только собственные значения.** Snapshot rate/topic-throttle/adjuster flags до захвата; check current==lastOwned перед restore. Если внешний оператор изменил значение, ownership lost, не перезаписывать внешнюю настройку старым snapshot. Документировать ограничение Kafka API: атомарного compare-and-set на конфиг нет; все изменения через CC сериализовать локальным lease, сторонние изменения обнаруживать read-back, не обещать полное исключение внешней гонки.

- [x] **5. PASS.** Целевые tests + `*ReplicationThrottleHelperTest`, `*ReplicationThrottleConfigWaitTest`. Повторный restore идемпотентен; clear после partial приводит к подтверждённому состоянию либо блокирует следующий запуск. Результат: действия применяются с доказуемым статусом и сохранением настроек оператора.

## Task 9: Coordinator в Executor и единственный владелец управления

**Зависимости:** Tasks5–8. **Отчёт:** `v2-task-09-executor-integration.md`.

**Files:**
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryControlCoordinator.java`.
- Create: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryControlOwnershipException.java`.
- Modify: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedPolicyModel.java`.
- Modify: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/Executor.java`, `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/ExecutionTaskManager.java`.
- Modify: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/KafkaCruiseControlRequestHandler.java`.
- Modify: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/config/constants/ExecutorConfig.java`.
- Modify: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/KafkaCruiseControl.java`.
- Modify: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/response/RecoveryControlStatus.java`, `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/handler/sync/RecoveryControlRequest.java`.
- Test: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryControlCoordinatorTest.java`.
- Test: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/ExecutorCoordinatedRecoveryTest.java`.
- Modify tests: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/ConcurrencyAdjusterTest.java`, `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/ExecutionTaskManagerTest.java`.

**Interfaces:**
- Consumes: policy/provider/progress/actuator. `RecoveryControlCoordinator.start(String executionId,CoordinatedSettings settings)`, `publishTasks(AsyncRecoveryProgressSampler.TaskSnapshot)` с отделёнными Movement descriptors всего оставшегося плана (не только ID), `onSafety(Safety)` из Task6, `status()`, `stop()` → completion future.
- Produces: cached statusV2 и события Decision/Apply/Confirm/Barrier/Effect, независимый2с scheduled tick. В `CoordinatedPolicyModel` ввести `Status` с полями wire ControlStatusV2 из Task2. `Executor.coordinatedRecoveryControlState()` и `KafkaCruiseControl.coordinatedRecoveryControlState()` возвращают этот Status; GET-обработчик сериализует его отдельным extension. Старый `RecoveryController` используется только legacy-path, новый coordinator — только V2.

- [x] **1. RED на независимость таймера.** Заблокировать describeLogDirs и executor progress check на latch; запустить virtual scheduler: на2/4/6с появляются policy ticks и stale decision без отпускания latch. Отдельно зависший actuator не допускает вторую запись, но stop/статус рассчитываются. RED: `./gradlew :cruise-control:test --tests '*RecoveryControlCoordinatorTest' --tests '*ExecutorCoordinatedRecoveryTest'`.

- [x] **2. Реализовать serial tick и подтверждение barrier.** По confirm action асинхронно capture source barrier; до её получения обычные действия не разрешены. Повтор capture того же generation идемпотентен. Ошибка barrier старит observation/блокирует рост; не объявлять cohort новой без source stamp. Внешние futures возвращают сообщения coordinator, state меняется одним потоком.

```java
actuator.apply(command).whenComplete((result, error) ->
    coordinatorExecutor.execute(() -> onActuationCompleted(command, result, error)));
```

`onActuationCompleted` — private метод coordinator; проверяет execution/generation, публикует подтверждение и запускает capture barrier. Поток tick не вызывает `future.get()` и не исполняет log-dir HTTP. Очередь bounded, старые replaceable ticks coalesce; safety/stop не теряются.

При смене `CachedObservation.sourceGeneration` сбросить сохранённое разрешение cohort и асинхронно переполучить barrier последнего подтверждённого поколения у текущего sourceInstanceId. Старый callback ограждается execution/source generation; один запрос в полёте, ограниченные повторы. Не оставлять policy с barrier прежнего источника навсегда в AWAITING_BARRIER_COHORT. Тест: подтверждённый adjustment → source restart → recapture без нового повышения R/C → два новых пригодных epochs; прежний barrier не разрешает рост.

- [x] **3. Подключить admission к существующей блокировке task manager.** PublishTasks формируется под коротким lock, worker не передаёт live mutable task collection. Actuator update C и admission читают согласованный manager state; при завершении scope убрать V2-хуки. Тест: A3→C1, ноль новых задач до естественного снижения A, задача не ABORTED. Порядок по риску меняет только PENDING, прежний компаратор не переписывать.

- [x] **4. Развести metrics-based adjuster и safety.** Пока V2 владеет inter-broker controls, metric-рекомендации stock не пишут cap/per-broker ограничения; MinISR recommendation при исходно enabled поступает `onSafety` как ограничение/STOP. Не отключать весь runnable так, чтобы пропала проверка MinISR; leadership-only регулирование сохраняется вне владельца inter-broker. Если MinISR был false, не включать его автоматически. Проверить прежнее true/false восстановление.

- [x] **5. Оградить ручные setters и все пути завершения.** При активном lease ручной update R/C/adjuster через CC бросает `RecoveryControlOwnershipException`; request handler отображает её в HTTP409 с executionId владельца, не400/500. В этой версии достаточно отказа409; explicit takeover можно выполнить остановкой управления с подтверждённой cleanup, после чего оператор меняет настройки. Не добавлять незащищённую параллельную запись. В finally/stop/error shutdown sampler/provider/coordinator, затем restore+verification. После неудачной cleanup новая операция запрещена.

- [x] **6. PASS и совместимость status.** Существующий GET `/kafkacruisecontrol/recovery_control?json=true` сохраняет legacy поля; для V2 добавляет versioned `coordinatedControl`, а не меняет meaning `currentThrottle`. Проверить REST, оба пути controller, MinISR и cleanup. Запустить целевые tests и `./gradlew :cruise-control:checkstyleMain :cruise-control:checkstyleTest`. Результат: новый метод встроен, обычный progress polling больше не определяет частоту его решений.

## Task 10: Протокол запуска Runner → Cruise Control и фиксация конфигурации

**Зависимости:** Tasks1–9. **Отчёт:** `v2-task-10-runner-control-protocol.md`.

**Files:**
- Modify: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/parameters/ParameterUtils.java`, `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/parameters/RebalanceParameters.java`.
- Modify: `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/handler/async/runnable/RebalanceRunnable.java`, `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/KafkaCruiseControl.java`, `C:/diplom/cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/Executor.java`.
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/client/HttpCruiseControlClient.java`, `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/client/HttpLoadGeneratorClient.java`.
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/client/RecoveryControlStatus.java`, `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/client/LoadGeneratorClient.java`.
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/results/FileExperimentResultStore.java`.
- Create: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/config/NormalizedControlConfig.java`.
- Create: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/metrics/ControlResourceService.java`.
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/metrics/MonitoringCollector.java`, `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/web/ExperimentApiController.java`.
- Test: `C:/diplom/experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/client/CoordinatedProtocolTest.java`.
- Test: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/CoordinatedRequestCompatibilityTest.java`.

**Interfaces:**
- Consumes: schema2, active generator session, settings hash, cached V2 metrics.
- Produces: opt-in query `recovery_control=true&recovery_control_mode=COORDINATED&recovery_control_session=<session>&recovery_control_config_sha256=<hash>`; RATE_ONLY uses its own mode. Existing boolean-only path remains legacy.
- CC nested `CoordinatedExecutionRequest(mode,loadSessionId,controlHash)` добавляется в `CoordinatedSettings.java`; новый overload executeProposals передаёт его вниз, старый overload делегирует null. `NormalizedControlConfig.canonicalJson(ExperimentSpec)` и `.controlHash(ExperimentSpec)` возвращают String.
- `LoadGeneratorClient.observationsV2()` → ObservationSnapshotV2; новый status в root содержит nullable ControlStatusV2, старые конструкторы/методы остаются.
- `ControlResourceService.publish(MonitoringSnapshot snapshot,String loadSessionId,Map<Integer,Map<String,Double>> verifiedCapacities)` и `latest()` → immutable resource JSON. Endpoint `GET /api/experiments/active/resource-observations` возвращает session/source/sequence/sampleUTC и per-broker kind/usage/capacity/capacitySource/ratio/measured. Он читает только cache, не вызывает MonitoringCollector.snapshot() под HTTP-lock. Публикация происходит из существующего периодического сбора; explicit CPUquota/calibration mapping обязателен для non-null ratio.

- [x] **1. RED на несовместимый источник до Kafka mutation.** WireMock возвращает metricsV1 для COORDINATED: запуск отклонён, POST rebalance не выполнялся. Новый snapshot с другим hash/session также отклонён. Boolean-only legacy запрос не приобретает новые query параметры. RED: `./gradlew :experiment-runner:test --tests '*CoordinatedProtocolTest'`.

```java
assertThatThrownBy(() -> client.startRecovery(spec))
    .isInstanceOf(IllegalArgumentException.class)
    .hasMessageContaining("metrics schemaVersion 2");
```

`spec` загружен полным schema2 fixture Task1; `client` — настоящий HttpCruiseControlClient с fake HTTP transport/WireMock, не Mock самого тестируемого client.

- [x] **2. Сохранить normalized config до запуска.** Приложить canonical input, full configuration hash, controlHash, policyVersion=`coordinated-v2`, source/session и software revisions. Передать controlSettings в generator, убедиться в ответном hash. CC перед стартовой записью rate/cap проверяет тот же payload/hash/session и фиксирует настройки; изменения snapshot controlSettings во время исполнения — error, не незаметная перенастройка.

- [x] **3. Протянуть request через существующий rebalance opt-in.** В ParameterUtils/RebalanceParameters зарегистрировать явные mode/session/hash с валидацией формата и разрешённых сочетаний; в runnable выполнить bounded preflight до executeProposals. Включить глобальный switch возможности V2 в ExecutorConfig с defaultfalse, но не менять defaults legacy. `dryrun=true` не захватывает lease/не пишет broker configs. Schema2 COORDINATED с текущим неподдержанным REMOVE_BROKER отклоняется до старта с объяснением использовать recovery rebalance; не позволять существующему remove-path молча проигнорировать control.

```text
schema1/boolean only → RecoveryController (legacy)
schema2/COORDINATED* + explicit request + sourceV2 → RecoveryControlCoordinator
schema2/FIXED → fixed R/C; STOCK → fixed R + stock adjuster; LEGACY_AIMD → old controller
```

- [x] **4. Убрать второго владельца из Runner.** Для COORDINATED* Runner не вызывает собственное переключение adjuster одновременно с lease CC; CC сохраняет/возвращает нужные flags. Для FIXED/STOCK/legacy старый контролируемый механизм остаётся. Не делать общий unconditional restore, который перезапишет чужую конфигурацию после ownership loss.

- [x] **5. Подключить optional resource cache и сохранять действия.** В MonitoringCollector выделить неблокирующий latestCached accessor; periodic collection публикует resource sample только с новым source sample sequence, не по повторному GET. `ControlResourceService` связывает CPU percent с выделенными cores, сеть/диск — с проверенной текущей calibration, invalid profile делает capacity unknown. Конфигурация `recovery.control.resource.url` необязательна; недоступность endpoint не ломает клиентский SLO. CC ResourceSampler Task5 проверяет session и freshness, resource ratio не выводится по host percentages без знаменателя.

Парсить status extension без подмены unknown нулём; добавлять append-only actions.jsonl и observations.jsonl в файловые результаты. Дубли seq/action ID не превращать в разные действия. Каждый action привязан executionId/generation, ошибки transport не выдаются за успешное применение.

- [x] **6. PASS и round-trip двух реализаций.** Проверить canonical hash общего fixture независимо в root и CC. `./gradlew :experiment-runner:test --tests '*CoordinatedProtocolTest' --tests '*HttpClientsTest' --tests '*FileExperimentResultStoreTest'`; в CC `./gradlew :cruise-control:test --tests '*CoordinatedRequestCompatibilityTest' --tests '*RequestParameterTest'`. Результат: воспроизводимый запуск через существующий API с явным выбором версии и проверкой совместимости.

## Task 11: Общий горизонт H, активация фаз и завершение cohort

**Зависимости:** Tasks1/4/10. **Отчёт:** `v2-task-11-measurement-lifecycle.md`.

**Files:**
- Create: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lifecycle/MeasurementTimeline.java`.
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lifecycle/ExperimentCoordinator.java`, `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/domain/ExperimentRecord.java`.
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lifecycle/ExperimentStateMachine.java`.
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lab/ResourceProfileScheduler.java`, `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/client/LoadGeneratorClient.java`.
- Modify: `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/core/RateSchedule.java`, `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/metrics/LoadMetricsService.java`, `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/web/LoadController.java`.
- Test: `C:/diplom/experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/lifecycle/MeasurementTimelineTest.java`, `C:/diplom/experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/lifecycle/CoordinatedExperimentLifecycleTest.java`.
- Modify tests: `C:/diplom/experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/core/RateScheduleTest.java`, `C:/diplom/experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/lab/ResourceProfileSchedulerTest.java`.

**Interfaces:**
- Consumes: MeasurementSpec, measured fault confirmation/operation start/finish, existing stop/cleanup.
- Produces: `MeasurementTimeline(Duration horizon,LongSupplier nanos,Clock utc)`, `faultConfirmed()`, `recoveryStarted()`, `recoveryFinished()`, `horizonReached()`, `snapshot()` с nullable UTC и local elapsed каждой отметки.
- `LoadGeneratorClient.activatePhases(String activationId)` и POST `/api/load/v2/phases/activate` `{loadSessionId,activationId}`. Endpoint возвращает sourceElapsed/UTC фактической активации. Повтор activationId идемпотентен. `ResourceProfileScheduler.start()` вызывается в той же фазе Runner; source и Runner nanoTime напрямую не сравнивать.

- [x] **1. RED: ранний конец recovery не завершает H.** Fake recovery закончилось на60с, H=120с от fault. На90с продолжаются нагрузка, метрики и scheduled profiles; завершение измерения только120с. Другой тест: при early CONTROL_ERROR на40с результат FAILED, coverage40/120, не достроенные80с успеха.

```java
@Test void recoveryFinishDoesNotShortenHorizon() {
  var nano = new java.util.concurrent.atomic.AtomicLong();
  var timeline = new MeasurementTimeline(Duration.ofSeconds(120), nano::get, Clock.systemUTC());
  timeline.faultConfirmed();
  nano.set(Duration.ofSeconds(60).toNanos());
  timeline.recoveryFinished();
  assertThat(timeline.horizonReached()).isFalse();
  nano.set(Duration.ofSeconds(120).toNanos());
  assertThat(timeline.horizonReached()).isTrue();
}
```

RED: `./gradlew :experiment-runner:test --tests '*MeasurementTimelineTest' --tests '*CoordinatedExperimentLifecycleTest'`.

- [x] **2. Ввести стадии V2 внутри существующего Run.** После PREPARING/warm-up — confirmed fault/H start, start recovery, activate phases. Сохранить recoveryFinishedAt отдельно; не ставить terminal COMPLETED до measurement/drain/cleanup. В V2 порядок переходов и deadline определяются monotonic elapsed/sequence: коррекция UTC не вызывает `clock moved before the last recorded state` и не меняет длительностьH. UTC сохраняется как наблюдавшаяся отметка вместе с elapsed, без искусственной подгонки. Проверка timestamp порядка V1 остаётся прежней; Summary V2 не применяет к UTC допущение монотонности. Общий timeout сценария должен покрывать подготовку+H+bounded drain+cleanup; несовместимые timeout/H отклонять до запуска. Schema1 продолжает прежний lifecycle.

```text
PREPARE → WARMUP → FAULT_CONFIRMED/H_START → RECOVERY_STARTED/PHASE_ACTIVATE
        → RECOVERY_FINISHED (optional) → H_END → COHORT_DRAIN → CLEANUP → terminal
```

- [x] **3. Явно активировать нагрузочные фазы.** До activation генератор держит warm-up/base rate. После source-local activation расписание меняет offered rate по elapsed от неё; не перезапускать session и не сбрасывать latency/pending. Resource schedule активируется Runner от recoveryStartedAt и пишет requested/actuallyApplied timestamps. Недопустимо сравнивать методы по фазам, уже прошедшим во время разной подготовки.

- [x] **4. Реализовать no-recovery control.** `measurement.noRecoveryControl=true` пропускает перемещения; self-healing выключен и проверен, обычные запросы/репликация продолжаются. Для общей фазовой привязки записать отдельный `controlPhasesActivatedAt` в точке, соответствующей запросу старта операции после отказа; `recoveryStartedAt` оставить null. Это явно помеченный контроль, не фиктивное восстановление с нулевой длительностью. На H выходить штатно.

- [x] **5. Завершать cohort запросов из H отдельно от SLO-интеграла.** На H зафиксировать stop scheduling, дать до configured delivery timeout drain. Запрос planned внутри H/completed после H сохраняется в cohort outcome, не в основном completed-in-H. Неответивший — unknown/timeout согласно факту. Источник возвращает границы H в своей шкале через capture измерительных markers; source фиксирует их при запросе Runner, пишет transport uncertainty. Не фильтровать cohort вычитанием nanoTime разных процессов. Для отчёта сохранять пару UTC/local markers, пограничные запросы при неопределённости явно учитывать как boundary-uncertain.

- [x] **6. PASS и cleanup.** Проверить unfinished кH=TIMEOUT, отказ источника=FAILED+partial coverage, повтор stop, restart Runner, cleanup failure→запрет следующего старта, откат/скачок UTC при неизменном nanoTime. `./gradlew :experiment-runner:test --tests '*CoordinatedExperimentLifecycleTest' --tests '*MeasurementTimelineTest' --tests '*ResourceProfileSchedulerTest' --tests '*RestartRecoveryTest' --tests '*ExperimentStateMachineTest'`; `./gradlew :load-generator:test --tests '*RateScheduleTest'`. Результат: сравнимый интервал обслуживания и отдельная длительность восстановления.

## Task 12: Явные квоты, параметризованные данные и изолированные ресурсы

**Зависимости:** Tasks10/11. **Отчёт:** `v2-task-12-reproducible-fixtures.md`.

**Files:**
- Modify: `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/kafka/KafkaMessagePublisher.java`, `C:/diplom/experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/LoadSpec.java`.
- Modify: `C:/diplom/experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/metrics/LoadMetricsService.java`.
- Modify: `C:/diplom/infrastructure/tests/prepare-acceptance-data.py`.
- Create: `C:/diplom/infrastructure/scripts/audit-client-quotas.py`.
- Create: `C:/diplom/infrastructure/profiles/v2-network-only.yaml`, `C:/diplom/infrastructure/profiles/v2-disk-only.yaml`.
- Create: `C:/diplom/infrastructure/scenarios/coordinated-v2/pilot-base.yaml`.
- Test: `C:/diplom/infrastructure/tests/test_v2_fixture.py`, `C:/diplom/infrastructure/tests/test_quota_audit.py`.
- Modify test: `C:/diplom/experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/kafka/KafkaMessagePublisherTest.java`.

**Interfaces:**
- Consumes: existing fixture builder, calibration/apply scripts, source counters.
- Produces: `LoadSpec.clientId()` с V2 default `replica-recovery-v2` и сохранением V1; `audit-client-quotas.py --client-id ID --output FILE` JSON с explicit/default user/client entities, effective producer/consumer quotas и источниками. Не путать client/user quotas и replication throttle.
- Fixture CLI расширяется `--payload-mib INTEGER` и `--client-quota {preserve,none,explicit}` с `--quota-bytes-per-second` для explicit. Старый вызов сохраняет legacy fixture; V2 всегда задаёт режим явно.

- [x] **1. RED на незаметную default quota.** Fake Kafka config output содержит default producer6МиБ/с; аудит обязан показать её влияние на client без override. Для V2 режима none все применимые ограничители отсутствуют/сняты в изолированном lab, а не только client-specific entry. Unit-test строит manifest без Kafka:

```python
from importlib.machinery import SourceFileLoader
quota_audit = SourceFileLoader("quota_audit", "infrastructure/scripts/audit-client-quotas.py").load_module()
def test_default_quota_is_not_invisible():
    effective = quota_audit.effective_quota(
        [{"entity": "default-client", "producer_byte_rate": 6291456}], "replica-recovery-v2")
    assert effective["producer_byte_rate"] == 6291456
    assert effective["source"] == "default-client"
```

`effective_quota(entries,client_id,user=None)` — чистая функция нового скрипта, возвращает dict; production парсер выделен от subprocess. RED: `python3 -m pytest infrastructure/tests/test_quota_audit.py infrastructure/tests/test_v2_fixture.py -q`.

- [x] **2. Ввести явный producer client.id и паспорт.** Сохранить acks/idempotence/retries/deliveryTimeout/buffer/batching/message size вместе с эффективными quotas, лидерами, rack, версиями, CPU quotas и свободным диском. Диагностика producer throttle/buffer доступна через source metrics, unknown не заменяется0.

```java
properties.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
```

Schema2 none — намеренное удаление квот только тестового стенда с сохранением исходного состояния; после cleanup восстановить исходное. Код не должен снимать квоты произвольного внешнего кластера.

- [x] **3. Параметризовать объём/размещение.** Количество records вычислять из payload bytes с учётом partitions и реального размера; manifest содержит planned/logical/measured bytes отдельно. Поддержать192МиБ smoke и увеличенный pilot dataset без копирования fixture функций. Верификация читает данные и фактическое placement до опыта. Live-write сценарий направляет часть генерации именно в восстанавливаемые partition IDs и фиксирует это.

- [x] **4. Разделить ресурсные профили.** Network-only меняет сеть при одинаковых CPU/disk; disk-only меняет только read/write cap при одинаковых CPU/network. Калибровать текущими scripts, сравнивать измеренный эффект с nominal. Если диск не поддерживает ограничение в текущей среде, результат UNKNOWN/NOT_ADMITTED с причиной, не подменять disk-only сетью и не объявлять тест выполненным. При доступной настройке только на старте применять её перед опытом и использовать профиль как статический изолированный случай; runtime disk-step обозначать недоступным отдельно.

- [x] **5. PASS и первый видимый артефакт.** Целевые Python/JUnit tests, затем короткий отдельный audit на lab без запуска матрицы. Результат: quota-audit.json, fixture.json, producer.json, calibration.json и pilot-base.yaml, где units и режим квоты явные; исторические данные не пересчитаны как будто квоты там не было.


Проверено 23 декабря: строгий `task12-audit.json` независимо подтвердил 51 первичный файл, 8/8 дисковых измерений через Docker API на работающем брокере, сетевую калибровку с её исходными identities, fixture/quota и чтение всех 1989 успешных live-write записей. 73 стартовых TimeoutException сохранены; полное чтение 8133 смещений, двойная очистка и finally подтверждены. Python: 102 PASS. Новый admission для будущих контейнеров этим не выдаётся; оставшийся общий regression gate относится к Task15.

## Task 13: Метрики H, исходы запросов и анализ действий

**Зависимости:** Tasks2/10/11. **Отчёт:** `v2-task-13-result-analysis.md`.

**Files:**
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/results/ExperimentMetricRow.java`, `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/results/ExperimentSummary.java`, `C:/diplom/experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/results/SummaryCalculator.java`.
- Create: `C:/diplom/analysis/coordinated_metrics.py`.
- Modify: `C:/diplom/analysis/build_dataset.py`, `C:/diplom/analysis/calculate_metrics.py`, `C:/diplom/analysis/plot_results.py`.
- Test: `C:/diplom/analysis/tests/test_coordinated_metrics.py`.
- Modify test: `C:/diplom/experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/results/SummaryCalculatorTest.java`.
- Create: `C:/diplom/docs/experiments/coordinated-v2/example-result/metrics.csv`, `C:/diplom/docs/experiments/coordinated-v2/example-result/requests.csv`, `C:/diplom/docs/experiments/coordinated-v2/example-result/actions.jsonl`.

**Interfaces:**
- Consumes: versioned snapshots/actions/raw requests and four timeline anchors.
- Produces: `coordinated_metrics.integrate_slo(rows,start_s,end_s,slo_ms,max_error_rate,max_sample_age_s)` → dict `{violation_seconds,latency_area_ms_s,observed_seconds,missing_seconds}`; `request_outcomes(requests,h_start,h_end,planned_totals)` → distinct completedInH/plannedInH counters; `planned_totals` содержит counts/sequence ranges Task3 для не дошедших до send запросов; `reaction_delays(events)` → stage timings with clock-domain labels.
- Новый summary schema2: completion-count error ratio, cohort outcome ratio, successful RPS, coverage, requested/applied R/C/A, phase markers, method outcome, probe outcomes и counts. Старый schema1/aggregation names сохраняются.

- [x] **1. RED на площадь и незаполненный хвост.**

```python
from analysis.coordinated_metrics import integrate_slo
def test_area_and_missing_tail():
    rows = [{"elapsed_s": 0, "p99_ms": 3000, "error_rate": 0},
            {"elapsed_s": 10, "p99_ms": 2000, "error_rate": 0}]
    result = integrate_slo(rows, 0, 30, 2500, max_error_rate=.03, max_sample_age_s=10)
    assert result["violation_seconds"] == 10
    assert result["latency_area_ms_s"] == 5000
    assert result["missing_seconds"] == 10
```

На [0,10] превышение500мс, [10,20] здоровое, [20,30] unknown. RED: `python3 -m pytest analysis/tests/test_coordinated_metrics.py -q`.

- [x] **2. Реализовать интегралы только по H и пригодному coverage.**

```python
area += max(0.0, p99_ms - slo_ms) * valid_duration_s
violation += valid_duration_s if p99_ms > slo_ms or error_rate > max_error_rate else 0.0
```

Для окон с all-errors p99 unknown, но известное превышение error SLO засчитывает нарушение; missing latency учитывается отдельно. Не заполнять неизвестную p99 нулём, не растягивать старый sample доH без age cutoff. Окно, пересекающее H boundary, имеет объявленную completed-window семантику; не выдавать p99-of-p99 за общий request percentile. Для точной проверки границ использовать raw requests. Риск-интеграл начинается faultConfirmed, даже если первые control snapshots позже.

- [x] **3. Развести знаменатели исходов.** `completedInH.errorRate=failedCompletedInH/allCompletedInH`; `plannedInH.problemOutcomeRate=(observedFailures+unknownAfterDrain)/allPlannedInH` с раздельными числителем errors/unknown. Late success/error planned-in-H учитывается во втором, не меняет первый интеграл. Planned-but-not-submitted — видимый generator scheduling gap, не успешный Kafka request. Сохранять counts, не усреднять оконные errorRate вместо request-weighted rate.

- [x] **4. Реализовать задержки реакции и эффект C.** На UTC-графиках обозначать uncertainty; decision→API→barrier elapsed вычислять внутри CC/source отдельно. Физический эффект — независимо наблюдаемые изменение measured P/admission/new starts, не сам CONFIRMED. Нет evidence — effect unknown. Вывести число записей, отменённых проб, шумовых реакций, overshoot, время устойчивого возврата и overhead; definitions/margins заморозить в Task17.

- [x] **5. PASS и проверяемый пример.** Python tests + `./gradlew :experiment-runner:test --tests '*SummaryCalculatorTest'`. В hand-checkable fixture включить TIMEOUT, FAILED с неполнымH, null diagnostics, delayed completion. Проверить Java/Python совпадают на общих показателях. Результат: таблица показывает исход/покрытие/сырые величины;90с и180000мс·с — только условные бюджеты, не универсальный критерий.

## Task 14: UI и CLI для новой конфигурации и состояния

**Зависимости:** Tasks10/11/13. **Отчёт:** `v2-task-14-ui-and-cli.md`.

**Files:**
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/resources/templates/index.html`, `C:/diplom/experiment-platform/experiment-runner/src/main/resources/templates/active.html`, `C:/diplom/experiment-platform/experiment-runner/src/main/resources/templates/results.html`.
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/resources/static/js/start-experiment.js`, `C:/diplom/experiment-platform/experiment-runner/src/main/resources/static/js/active-experiment.js`, `C:/diplom/experiment-platform/experiment-runner/src/main/resources/static/js/results-experiment.js`.
- Modify: `C:/diplom/experiment-platform/experiment-runner/src/main/resources/static/js/ui.js`.
- Modify: `C:/diplom/infrastructure/scripts/run-experiment.sh`, `C:/diplom/infrastructure/tests/ui-behaviour.cjs`.
- Modify tests: `C:/diplom/experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/web/PageControllerTest.java`, `C:/diplom/experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/web/ExperimentApiControllerTest.java`.

**Interfaces:**
- Consumes: existing REST Runner и V2 extension status; CLI передаёт тот же YAML/JSON.
- Produces: выбор явного mode/schema, отображение requested/applied R,C/A, phase/admissionState, причины решения, возраста данных, ожидания подтверждения/эффекта. Две конфигурации из UI/CLI должны иметь одинаковый canonical controlHash.

- [x] **1. RED на равенство payload и unknown.** В существующий JS test harness добавить V2 fixture: сериализация UI сохраняет все control groups/measurement и не меняет mode; unknown appliedR отображается «не подтверждён», не0. Legacy fixture сохраняет schema1.

```javascript
assert.equal(payload.schemaVersion, 2);
assert.equal(payload.recovery.control.mode, 'COORDINATED');
assert.equal(payload.recovery.control.throttle.initialBytesPerSecond, 1048576);
```

`payload` — фактически перехваченный POST существующего UI harness, не отдельно написанный объект. RED: `node infrastructure/tests/ui-behaviour.cjs` из `/mnt/c/diplom`.

- [x] **2. Расширить существующую форму.** Новые настройки редактируются через прежний YAML/форму, ошибки API показывают путь поля. Не добавлять независимый набор JS defaults, отличающийся от Runner. Смена режима явная; после старта frozen config read-only.

- [x] **3. Показать R/C/A и временные отметки раздельно.**

```javascript
const appliedRate = status.coordinatedControl?.applied?.rateBytesPerSecond ?? null;
const active = status.coordinatedControl?.activeMovements ?? null;
```

На графике R requested — отдельная линия от applied; C иA — отдельная шкала, MiB/s выводить как bytes/(1024*1024). Отмечать decision/confirm/barrier/effect, фазы нагрузки и H; в no-recovery контроле recoveryTime — отсутствует, не0. Пояснить DRAINING: активные завершаются, новые ограничены. Не публиковать процент ресурса при неизвестной ёмкости.

- [x] **4. Проверить полный сценарий без нового UI-стека.** Start→observe→stop→results с тем же API через UI и script. Отсутствие метрик/partial apply/conflict отражаются текстом и состоянием, не одним цветом. Сохранять ссылки на raw inputs/actions/observations; не загружать бесконечный raw request CSV в браузер.

- [x] **5. PASS.** Node harness, `./gradlew :experiment-runner:test --tests '*PageControllerTest' --tests '*ExperimentApiControllerTest'`. В Task15 дополнить реальной browser acceptance существующим Playwright. Результат: метод можно запустить и объяснить по экрану без чтения server logs.

## Task 15: Техническая приёмка V2 и регрессия первой версии

**Зависимости:** Tasks1–14. **Отчёт:** `v2-task-15-technical-acceptance.md`.

**Files:**
- Create: `C:/diplom/infrastructure/tests/coordinated-acceptance.sh`, `C:/diplom/infrastructure/tests/coordinated-check.py`.
- Modify: `C:/diplom/infrastructure/tests/acceptance-runtime.sh`, `C:/diplom/infrastructure/tests/acceptance-ui.cjs`.
- Create: `C:/diplom/infrastructure/scenarios/coordinated-v2/acceptance.yaml`.
- Create: `C:/diplom/cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/CoordinatedReplayTest.java`.
- Create: `C:/diplom/cruise-control/cruise-control/src/test/resources/coordinated-v2/traces.json`.
- Test: `C:/diplom/infrastructure/tests/test_coordinated_check.py`.

**Interfaces:**
- Consumes: настоящий V2 pipeline; существующий lab runtime, START/STOP REST.
- Produces: `coordinated-acceptance.sh --case NAME --output NEW_DIR` и `coordinated-check.py --case NAME --evidence DIR`; cases `rate-up-down`, `concurrency-up-down`, `draining`, `stale`, `source-lost`, `source-restart`, `conflict`, `partial-apply`, `stop-restart`, `legacy`, `ui`. Общий `--case all` последовательный, не параллельный.
- `coordinated-check.check_case(case:str,evidence:dict)->dict` возвращает passed, reasons, coverage и факты; exit1 на несоблюдённом критерии, exit2 на несовместимых/неполных входных файлах.

- [x] **1. RED на логическую подмену решения применением.** Synthetic evidence содержит decisionR2, но appliedR1: rate-up-down обязан FAIL. Evidence содержит C1/A3 и запуск новой задачи — draining FAIL. Данные CONFIRMED без последующего observed effect не доказывают реакцию Kafka.

```python
from importlib.machinery import SourceFileLoader
checker = SourceFileLoader("coordinated_check", "infrastructure/tests/coordinated-check.py").load_module()
def test_requested_does_not_prove_applied():
    evidence = {"decisions": [{"targetR": 2097152}], "confirmed": [], "starts": []}
    assert checker.check_case("rate-up-down", evidence)["passed"] is False
```

RED: `python3 -m pytest infrastructure/tests/test_coordinated_check.py -q`.

- [x] **2. Подготовить независимые replay traces.** Формат JSON содержит начальный State, упорядоченные Input/events и ожидаемые Decision reason/limits. Добавить irregular epochs, old cohort after barrier, severe overdue during growth pause, C probe then R protection, session reset, stop/late callback. В JUnit загружать traces и вызывать настоящий evaluate. Replay подтверждает только логику решений, не новое качество Kafka от воображаемых действий.

- [x] **3. Реализовать driver без копирования старой серии.** Использовать runtime helpers, собственный EXIT trap, собственный список коротких случаев. Новая сборка и версии пишутся в паспорт. Не source старый `end-to-end.sh` как библиотеку: он создаёт собственный evidence и запускает действия. Общие необходимые функции вынести из него в используемый обоими helper-файл `C:/diplom/infrastructure/tests/acceptance-common.sh`, сохранив старые вызовы.

```bash
bash /mnt/c/diplom/infrastructure/tests/coordinated-acceptance.sh \
  --case rate-up-down --output /mnt/c/diplom/results/coordinated-v2/acceptance/rate-01
```

- [x] **4. Выполнить короткие системные случаи.** Реальные R changes/read-back; C increase/decrease и natural draining; cached HTTP200/source restart/lost source; conflict at actual minimum; partial/timeout injected через fake backend для недетерминируемых ошибок Kafka и system stop/cleanup на реальном lab. Не называть fake частичный отказ брокеров реальным измерением. Для R/C effect сохранить actual task start ledger и measured progress. Browser-проверка проходит тот же запуск, а не другой ручной YAML. Подтверждено20декабря: current-closure-10/11 и применимые исторические случаи, исходные build/environment identities и ограничения перечислены в `docs/implementation/v2-task-15-technical-acceptance.md`; полная регрессия шага6 завершена 22 декабря (R4, 1433 теста: 1432 PASS/1 прежний SKIP).

- [x] **5. Проверить границы памяти и фоновые workers.** Длинная synthetic последовательность10тыс epochs не растит retained buffers сверх64epochs/8barriers и active pending. Остановить во время HTTP/log-dir/actuation, убедиться в отсутствии последующих записей и оставшихся worker threads. Проверить запуск нового execution со старым запоздалым callback. На реальном lab повтор cleanup должен подтвердиться дважды; не требовать нулевых пользовательских настроек, требовать возвращение зафиксированных исходных.

- [x] **6. Выполнить regression gate и сохранить результат.** Все три Java-модуля платформы; CC targeted V2 + legacy tests + checkstyle; Python/Node tests. Полный CC test suite выполнить один раз перед заморозкой, существующие несвязанные failures перечислить явно. Пройти legacy schema1 FIXED/AIMD smoke. Технический gate требует PASS всех обязательных V2 случаев и подтверждённую cleanup. До этого не переходить к финальной матрице.


Итог шага 6 на 22 декабря: full-regression-r4, 152 JUnit XML, Checkstyle main/test, 14/14 ExecutorTest, source/JAR identity, finally и свежая очистка независимо подтверждены. Все 11 случаев квалифицированы с исходными build/environment identities. Прежний legacy metadata timeout и OWNERSHIP_LOST не объявляются исправленными; сравнительная эффективность, оставшиеся части Tasks12/13 и пилот Task16 этим gate не закрываются. Подробности и ссылки — в отчёте Task15.


Продолжение 23 декабря: для новой диагностической телеметрии вызовов Kafka Admin API шаг 6 временно открыт повторно. Прежний R4 остаётся успешным историческим результатом; новая сборка требует собственного regression gate. Tasks16–20 не запускаются.

## Task 16: Пилот реакции исполнительных механизмов и контроль без восстановления

**Зависимости:** Tasks12/15. **Отчёт:** `v2-task-16-actuator-pilot.md`.

**Files:**
- Create: `C:/diplom/infrastructure/tests/run-coordinated-pilot.sh`.
- Create: `C:/diplom/infrastructure/scenarios/coordinated-v2/pilot-r-step.yaml`, `C:/diplom/infrastructure/scenarios/coordinated-v2/pilot-c-step.yaml`, `C:/diplom/infrastructure/scenarios/coordinated-v2/pilot-no-recovery.yaml`.
- Create: `C:/diplom/analysis/coordinated_pilot.py`.
- Test: `C:/diplom/analysis/tests/test_coordinated_pilot.py`.
- Create: `C:/diplom/docs/experiments/coordinated-v2/pilot-protocol.yaml`, `C:/diplom/docs/experiments/coordinated-v2/pilot-report.md`.

**Interfaces:**
- Consumes: calibrated lab, fixed user load, bounded scriptable rate/C changes через тот же единственный actuator.
- Produces: pilot driver `--case r-step|c-step|no-recovery|dataset-duration --output NEW_DIR`, `python3 -m analysis.coordinated_pilot EVIDENCE_DIR --output OUT_DIR`; новый режим алгоритма не добавляется — pilot commands задаются заранее записанным script/fixture actuator input через специальный тестовый профиль, отключённый вне pilot.
- `coordinated_pilot.effect_delay(samples,confirmed_s,baseline,target,tolerance)` → nullable seconds; функция получает явную tolerance из pilot protocol, не выбирает её по графику постфактум.

- [x] **1. RED на отличие ACK и физического эффекта.** Синтетическая trace: confirm2с, первые устойчивые measured изменения6с → effect delay4с. Без подтверждённого изменения возвращается null, не0.

```python
from analysis.coordinated_pilot import effect_delay
def test_confirmation_is_not_effect():
    samples = [(2, 1.0), (4, 1.0), (6, 2.0), (8, 2.0)]
    assert effect_delay(samples, 2, 1.0, 2.0, tolerance=.1) == 4
```

RED: `python3 -m pytest analysis/tests/test_coordinated_pilot.py -q`. Для пилота criterion — два последовательных измеренных samples в заданной полосе; этот критерий не обещает установившуюся сетевую скорость при любом R.

- [x] **2. Зафиксировать pilot protocol до опыта.** Начальные параметры §9, одинаковые SLO/producer/load, паспорт квот, R-ступени1→2→4→1МиБ/с при фиксированномC, отдельно C1→2→3→1 при фиксированномR; каждая ступень30с после подтверждения при достаточном наборе данных. Если dataset заканчивается раньше — это pilot-invalid, увеличить объём до повторной попытки с сохранением обеих попыток. Сначала делать no-recovery control со ступенью пользовательской нагрузки и теми же fault/resources.

- [x] **3. Запустить короткий quota/control pilot и проверить источник.** Верифицировать отсутствие наследованного quota, offered/sent/completed/successfulRPS, отсутствие generator scheduling backlog в допустимом профиле. Если SLO без перемещений нарушается — case помечается unattainable/control-bad, не исправлять его тайной сменой thresholds. Для главной реакции выбрать достижимые фазы, для conflict оставить отдельный заведомо трудный случай.

```bash
bash /mnt/c/diplom/infrastructure/tests/run-coordinated-pilot.sh \
  --case no-recovery --output /mnt/c/diplom/results/coordinated-v2/pilot/control-01
```

- [x] **4. Выполнить R-step и C-step отдельно.** Сохранить decision period, отправку/ACK/read-back, barrier latency, measured B/P, starts/A/C, влияние на p99/errors и реальную задержку эффекта. Период2с остаётся периодом решений, не измеренным временем реакции Kafka. Начальные15с пробыC/4сsettle пересмотреть только именованной ревизией pilot, если эффект ещё не различим.

- [x] **5. Подобрать объём и допустимость профилей.**192МиБ оставить для overhead; увеличить active dataset так, чтобы fastest fixed сохранял копирование>=3мин и прошёл все нужные фазы. Предварительно оценить дисковый запас с replication overhead, log/CSV/Docker ростом. Если не помещается — укоротить/переставить фазы на пилоте, повторить протокол до final freeze; не исключать быстрый baseline из-за неудобного объёма. Диск отдельно измерить, подтверждённую сетевую ёмкость не переносить на disk profile.

- [x] **6. PASS пилота как проверяемый результат.** `python3 -m analysis.coordinated_pilot ... --output ...` строит ступениR/C и интервалы реакции; report содержит все попытки, допуски/ошибки, доступные ресурсы и рекомендуемую ревизию. Если эффект не идентифицируется, исправить наблюдение/длительность и повторить pilot, не объявлять control ready по одному HTTP200. Итог: измерено, как быстро стенд исполняет наши воздействия и где SLO достижим.

Итог Task16: все четыре требуемых случая допущены по протоколу r4; сохранены восемь попыток. Для R ответ оценивателя включает окно 12 с; естественное снижение активных задач после уменьшения C заняло 90,218 с. На измеренном дисковом профиле подтверждено не менее 350,898 с активной работы при требуемых 180 с. Полное восстановление за горизонт не завершено. Допуск остальных профилей и одинаковые объёмы для сравнительной серии фиксируются отдельно, не считаются доказанными этим пилотом. Подробности: `docs/experiments/coordinated-v2/pilot-report.md`.

## Task 17: Сильные baseline, замороженный протокол и порядок серии

**Зависимости:** Task16. **Отчёт:** `v2-task-17-frozen-experiment-protocol.md`.

**Files:**
- Create: `C:/diplom/analysis/coordinated_campaign.py`.
- Create: `C:/diplom/infrastructure/scenarios/coordinated-v2/methods.yaml`, `C:/diplom/infrastructure/scenarios/coordinated-v2/scenarios.yaml`.
- Create: `C:/diplom/docs/experiments/coordinated-v2/final-protocol.yaml`.
- Test: `C:/diplom/analysis/tests/test_coordinated_campaign.py`.

**Interfaces:**
- Consumes: saved pilot evidence/config/calibration, all admitted profiles, six methods.
- Produces CLI:

```text
python3 -m analysis.coordinated_campaign freeze --protocol FILE --pilot-evidence DIR --output MANIFEST
python3 -m analysis.coordinated_campaign plan --manifest MANIFEST --output ORDER_CSV
python3 -m analysis.coordinated_campaign render --manifest MANIFEST --order N --output INPUT_JSON
python3 -m analysis.coordinated_campaign verify --manifest MANIFEST
```

- Python functions `blocked_order(scenarios,methods,repeats,seed)->list[dict]`, `freeze_protocol(protocol,pilot_evidence)->dict`. Manifest хранит canonical inputs, hashes исходников/profile/data, frozen settings revision, repeat/failure rules, H по сценарию, критерии effect/healthy/coverage и pilot provenance.

- [ ] **1. RED на парную рандомизацию и immutability.**

```python
from analysis.coordinated_campaign import blocked_order
def test_each_block_contains_all_six_methods_once():
    methods = ["fixed-low", "fixed-pilot", "stock", "legacy", "rate-only", "coordinated"]
    rows = blocked_order(["stable", "load-step", "network", "disk"], methods, 5, 20261128)
    assert len(rows) == 120
    for scenario in ["stable", "load-step", "network", "disk"]:
        for repeat in range(1, 6):
            assert sorted(r["method"] for r in rows
                          if r["scenario"] == scenario and r["repetition"] == repeat) == sorted(methods)
    assert rows == blocked_order(["stable", "load-step", "network", "disk"], methods, 5, 20261128)
```

После freeze изменить хоть один input hash — verify обязан FAIL до следующего запуска. RED: `python3 -m pytest analysis/tests/test_coordinated_campaign.py -q`.

- [ ] **2. Подобрать baseline по отдельному pilot evidence.** Fixed-lowR1; fixed-pilot выбирать среди заранее заданных R-кандидатов1/2/4МиБ/с и C1/2/4/6 на допустимых пилотных случаях, критерий: сначала соблюдение обоих SLO при adequate coverage, затем меньший recoveryTime; если ни один не проходит — Pareto-компромисс, явно пометить. RATE_ONLY fixedC выбрать среди1/2/4/6 по тому же независимому pilot, COORDINATED получает тот же initialC/R и тот же разрешённый диапазон R/статические caps. Не объявлять C2 сильным baseline только потому, что он был начальным default.

- [ ] **3. Зафиксировать шесть методов.** Во всех core cases riskOFF. STOCK имеет тот же hard globalmax и per-broker limits, собственный adjuster работает и не зажат initialC2; записывать его фактические caps/A. LEGACY сохраняет старые времена/правила, но получает те же load/quotas/H и сопоставимые bounds. RATE_ONLY использует новый observation/rate path с постояннымC; основной COORD использует все механизмы. Safety stale рассматривается отдельно в Task19: не засчитывать safety-изменениеC как ordinary rate-only эффект.

- [ ] **4. Заморозить четыре core scenarios и H.** Stable low, sustained load up/down, network-only, disk-only. У каждого — no-recovery control и самостоятельное подтверждение достижимости SLO/реального resource effect до admission. Фазы от recoveryStarted, H от faultConfirmed, init15мин только стартовый ориентир; окончательноеH/объём выведены из пилота. Если disk-only не admitted, protocol явно blocked на этом случае; можно продолжать другие группы, но не называть неполные90/120 опытов всей матрицей. Ресурсный случай не заменяется другим после просмотра final results.

- [ ] **5. Зафиксировать исходы и повторы.** Не менее5 попыток на пару6×4=120 основных попыток. Случаи/повторы формируют paired blocks; порядок методов внутри блока рандомизирован, seed сохранён, нагрузка/data seed одинаковы. TIMEOUT — исход метода; FAILED инфраструктуры/управления — отдельный исход. Повтор технического сбоя допустим по заранее заданному правилу (максимум1 дополнительная попытка с тем же input, новым attemptId), исходная запись остаётся. Не добирать выборку молча до5успехов и не исключать худший метод. Если есть ресурс только на меньшую серию, назвать её отладочной и явно изменить объём с пользователем до запуска, не выдавать за final≥5.

- [ ] **6. PASS и read-only manifest.** `python3 -m pytest analysis/tests/test_coordinated_campaign.py -q`, затем freeze/plan/verify. Для исходногоH15мин только120core дают30часов измерения без подготовки/cleanup/пилота; не обещать завершение за один короткий запуск. Изменение настроек после freeze создаёт другую revision и новую серию, не редактирует исходный manifest. Результат: параметры и порядок экспериментов существуют до получения итоговых результатов.

**Уточнение admission после Task15 (5 декабря).** Для всех шести методов одинаково подтверждать фактическую работу: исходное состояние fixture и собственный журнал задач/допуска либо независимые снимки размещения до и после, полученные до возврата отказавшего узла при cleanup. HTTP Completed/idle сами по себе не доказывают восстановление. Не требовать обязательного попадания ACTIVE в poll или ненулевых байтов: быстрое или пустое перемещение допустимо. No-recovery и действительно уже выполненный план допустимы как операции, но не как быстрое восстановление положительного объёма. Правила и источники доказательства включить в frozen manifest.

## Task 18: Основная сравнительная серия с сохранением всех попыток

**Зависимости:** Task17 и подтверждённый технический gate. **Отчёт:** `v2-task-18-main-campaign.md`.

**Files:**
- Create: `C:/diplom/infrastructure/tests/run-coordinated-experiments.sh`.
- Modify: `C:/diplom/analysis/coordinated_campaign.py`.
- Test: `C:/diplom/infrastructure/tests/test_coordinated_resume.py`.
- Create: `C:/diplom/docs/experiments/coordinated-v2/campaign-ledger.md`.

**Interfaces:**
- Consumes: immutable manifest/order and preparation/runtime helpers.
- Produces: `run-coordinated-experiments.sh --manifest FILE --first N --last N --output NEW_OR_EXISTING_DIR`; append-only attempts.jsonl, per-run inputs/artifacts/status, resume после verify. `coordinated_campaign.record_attempt(manifest,ledger,order,attempt_id,result_path)` и `next_pending(manifest,ledger)->list[int]` сохраняют неуспешные исходы, не повторяют законченные без явного retry-rule.

- [ ] **1. RED на resume без потери TIMEOUT.** Synthetic ledger: order1COMPLETED,2TIMEOUT,3FAILEDretryAllowed. `next_pending` не возвращает1/2;3 идёт как дополнительный attempt с сохранением старого. Изменившийся manifest блокирует resume. RED: `python3 -m pytest infrastructure/tests/test_coordinated_resume.py -q`.

```python
assert ledger[0]["outcome"] == "COMPLETED"
assert ledger[1]["outcome"] == "TIMEOUT"
assert retry_entry["previousAttemptId"] == failed_entry["attemptId"]
```

Здесь ledger/entries — JSONL, фактически записанный вызовами record_attempt в temporary directory теста; итоговые расчёты используют все строки.

- [ ] **2. Реализовать admission перед каждым опытом.** Manifest hashes, питание/режим производительности из паспорта, свободный диск, здоровье brokers, placement/data fixture, квоты, calibration validity и подтверждённая предыдущая cleanup. Различать power/thermal warning и отказ стенда; не объявлять единичное изменение питания доказанной причиной результатов. При недостатке диска остановиться с сохранением status, не удалять volumes/cache автоматически посреди серии.

```text
verify manifest → verify cleanup → verify fixture/quotas/resources → record attempt STARTED
→ Runner start → watch actual terminal/H → copy raw files → verify cleanup → record outcome
```

- [ ] **3. Проверить PASS runner/resume и запустить один полный блок всех6методов.** Сначала `python3 -m pytest infrastructure/tests/test_coordinated_resume.py -q`, затем короткая fake-runner проверка driver EXIT/cleanup/ledger. Реальные6опытов — уже замороженные final inputs, а не подбор параметров. Проверить file completeness/отсутствие перепутанных sessions/anchors. При обнаружении бага остановить серию, зафиксировать invalidation boundary и новую revision; не исправлять данные задним числом. Дальше продолжать остальную серию только с согласованным протоколом.

```bash
bash /mnt/c/diplom/infrastructure/tests/run-coordinated-experiments.sh \
  --manifest /mnt/c/diplom/results/coordinated-v2/frozen/manifest.json \
  --first 1 --last 6 --output /mnt/c/diplom/results/coordinated-v2/final-series
```

- [ ] **4. Продолжить оставшиеся блоки и сохранять промежуточный статус.** Новые first/last берутся из order.csv; script пишет current.json с run/order/method/phase/startedAt/lastObservationAt/log paths. Каждый следующий опыт ждёт проверку cleanup. Длительный script нельзя оставлять неидентифицированным процессом: status содержит PID/process start identity, команду и безопасный способ stop через Runner. Разделять «запущен», «измеряет», «завершился» и «получен итог анализа».

- [ ] **5. Закрыть серию проверкой покрытия.** Количество planned attempts, started/completed/TIMEOUT/FAILED/notAdmitted и дополнительные retries сходится с ledger. Для каждого core admitted case есть5плановых попыток каждого метода, а не обязательно5успехов. Скопировать все raw источники, action confirmations, hashes и cleanup result; full filesComplete не подразумевает full measurement coverage. Результат: повторная честная выборка для сравнения, не заранее заданный выигрыш нового метода.

## Task 19: Целевые проверки, порядок по риску и абляции

**Зависимости:** Task17; может выполняться отдельными последовательными блоками до или после Task18. **Отчёт:** `v2-task-19-targeted-experiments.md`.

**Files:**
- Create: `C:/diplom/infrastructure/scenarios/coordinated-v2/targeted.yaml`.
- Modify: `C:/diplom/analysis/coordinated_campaign.py`, `C:/diplom/infrastructure/tests/coordinated-check.py`.
- Test: `C:/diplom/analysis/tests/test_coordinated_targeted.py`.
- Create: `C:/diplom/docs/experiments/coordinated-v2/targeted-protocol.yaml`.

**Interfaces:**
- Consumes: fixed policy revision и прежний `DomainAwareRecoveryRiskPolicy`/risk strategy.
- Produces: отдельный targeted manifest/order с заранее записанными comparisons; `blocked_order` переиспользуется. Количество повторов для количественных пар фиксируется до опыта, предпочтительно5; функциональный fault-test может быть1, но не объявляется сравнительной статистикой.

- [ ] **1. RED на факторную чистоту.** Test-render пары riskOFF/ON отличается только risk flag/порядком pending при одинаковыхR/C/settings. Ablation startupOFF и earlySignalsOFF отличаются только своим reaction flag. Unknown metrics case не изменяет SLO и H. RED: `python3 -m pytest analysis/tests/test_coordinated_targeted.py -q`.

```python
assert control["recovery"]["control"] == risk["recovery"]["control"]
assert control["recovery"]["riskOrderingEnabled"] is False
assert risk["recovery"]["riskOrderingEnabled"] is True
```

Остальные поля сравнить deep equality после удаления только разрешённого различия; нельзя подменять партию данных и считать это тем же рисковым случаем.

- [ ] **2. Зафиксировать обязательные targeted cases.** Short bursts; low sample count; source unavailable/cached/regression/restart; impossible SLO verified no-recovery; live writes into recovering partitions; combined load/resources; critical placement and negative risk control. Записать по каждому trigger, ожидаемый state/action и доказательство: например, early overdue появляется до callback, stale только послеage6с, конфликт только после фактическогоA≤Cmin.

- [ ] **3. Проверить пользу каждого нового механизма.** На заранее выбранном long-step case сравнить COORDINATED/RATE_ONLY; затем full/startupOFF и full/earlySignalsOFF, одинаковые initialR/C и hard bounds. Для каждого эффекта показать reaction/violation/recovery tradeoff. Результат одной изменённой нагрузки не распространять на все случаи. У RATE_ONLY даже stale fallback не меняетC, поскольку его Cmin=initial=max; если наблюдается изменение, это ошибка реализации/метки режима, а не выигрыш чистой rate-only политики.

- [ ] **4. Выполнить парные risk-проверки.** Один и тот же R/C method, ограниченный admission/slack, положительное размещение с реально более уязвимой партицией и отрицательное без различий. Показать pending order и первый реальный task start, copies/domains, критические partition-seconds/time-to-safe. Уже запущенные задачи не переставлять; отсутствие свободного слота не выдавать за ошибку risk policy. Цель — проверить сохранённый механизм, не разработать новый score.

- [ ] **5. PASS по семантике, отдельно оценка выигрыша.** Сохранить targeted ledger и все исходы. Полезная диагностическая развязка: late observation versus late API versus no physical effect; zero-progress при положительномR versus плохойSLO уже без recovery; C-probe invalid versus useful. Не требуется полный декартов продукт targeted cases×6methods×5повторов. Результат: объяснение причин поведения, подтверждённое отдельными опытами.

## Task 20: Итоговый анализ, документация и проверка гипотезы

**Зависимости:** Tasks18/19. **Отчёт:** `v2-task-20-final-analysis.md`.

**Files:**
- Modify: `C:/diplom/analysis/coordinated_metrics.py`, `C:/diplom/analysis/plot_results.py`.
- Create: `C:/diplom/docs/experiments/coordinated-v2/results-report.md`, `C:/diplom/docs/experiments/coordinated-v2/reproduction.md`.
- Modify: `C:/diplom/docs/implementation/README.md`.
- Test: `C:/diplom/analysis/tests/test_coordinated_metrics.py`.

**Interfaces:**
- Consumes: immutable final/targeted manifests, all attempts, versioned data.
- Produces CLI `python3 -m analysis.coordinated_metrics --manifest FILE --attempts LEDGER --output DIR` и расширение существующего plot CLI опцией `--coordinated-v2 DIR`; old CLI по-прежнему работает. Выход: attempts.csv, aggregates.csv, paired-differences.csv, failures.csv, plots/ и metadata.json с hashes.
- Функция `paired_differences(rows,reference,metric)->list[dict]` сопоставляет scenario/repetition/seed, не смешивает unpaired успешные остатки разных блоков. TIMEOUT хранится как right-censored/не завершилось кH, не заменяется точным recoveryTime=H.

**Дополнительная обязательная проверка анализа.** Fixture с положительным планом, Executor0 и Runner COMPLETED должен сохраняться как NO_WORK/WORK_UNVERIFIED с research recoveryTime=null; операционная длительность остаётся отдельной. Добавить тесты настоящего already-applied/no-recovery и быстрого перемещения между polls. Критерий одинаков для STOCK/FIXED/legacy/V2 и не требует наличия V2 coordinator. Если снимки подтверждают завершение только к H, хранить границу/интервал, не выдумывать точный момент. До реализации этой проверки такие попытки не допускаются в сравнительную серию.

- [ ] **1. RED на выборочное удаление плохих исходов.** Synthetic5пар, одна TIMEOUT и одна technicalFAILED. Summary показывает оба исхода; статистика completed recovery duration явно условна по завершённым, failure/timeout counts и coverage рядом. Блок с отсутствующим baseline не превращается в нулевой эффект. RED: `python3 -m pytest analysis/tests/test_coordinated_metrics.py -q`.

```python
assert summary["plannedAttempts"] == 5
assert summary["timeouts"] == 1
assert summary["technicalFailures"] == 1
assert summary["completedRecoveryTimesCount"] == 3
```

`summary` — агрегат нового CLI над временными fixture attempts, не hand-written output.

- [ ] **2. Построить обязательные таблицы и графики.** Per-case distributions/paired differences recoveryTime, violation duration/area, request error counts/rates, successRPS; reaction timeline; R requested/applied +C/A+B/P; tradeoff/Pareto; probe useful/no_gain/incomparable; risk pair; no-recovery control. Показывать все points при5повторах и разброс, а не только среднее. Bootstrap interval, если выводится, подписать exploratory и resample paired blocks; не заявлять, что5автоматически дают точный95%вывод. Старые36 — отдельный исторический раздел без объединения выборок.

- [ ] **3. Отделить технический итог от исследовательского.** Таблица technical acceptance Task15 и факты pilot отдельно от comparison hypothesis. Нельзя писать «метод лучше», если уменьшена только задержка вычисления, но не эффект на обслуживание; нельзя писать «доказана невозможностьSLO» только из конфликтаRmin/Cmin. Показать диапазоны, где сильныйFIXED/STOCK лучше, причины и ограничения one-PC/логическихдоменов. Условные бюджеты90с/180000мс·с дополнить raw quantities и чувствительностью, не использовать один цвет как доказательство.

- [ ] **4. Записать воспроизведение и происхождение решений.** Exact environment/software revisions, quotas, inputs/hashes, порядок, команды анализа, evidence paths, definitions/window/clock uncertainty, failure rules. Связать STARTUP/early trend/coordinator с исследованием и bibliography, различать известную идею и собственную интеграцию/правила. Отдельно назвать недоступные cases и причины; не заявлять промышленную эквивалентность стенда.

- [ ] **5. PASS и final gate.** `python3 -m pytest analysis/tests -q`, контроль неизменности manifests, пересчёт примерных fixtures, проверка наличия всех raw files и отсутствие запущенных lab/worker процессов. Итоговый отчёт отвечает: что создано, что реально применялось, как измерено, где выигрыш/проигрыш, что осталось неизвестным. При отрицательном результате задача реализации может быть выполнена; исследовательская гипотеза помечается не подтверждённой, параметры по итоговой серии не перенастраиваются.

## Контрольные результаты по этапам

| После задачи | Что можно показать |
| --- | --- |
| 4 | HTTP-наблюдения: успешные/ошибочные/ожидающие запросы, epochs и cohort после barrier |
| 7 | Чистая политика на независимых последовательностях: быстрый STARTUP, защита без ожидания cooldown, C-probes/conflict/stale |
| 10 | Одно реальное execution меняет R/C, запрошенные/подтверждённые значения видны отдельно |
| 14 | Запуск/остановка и графики из того же UI/CLI, одинаковый нормализованный input |
| 15 | Техническая приёмка новой версии и регрессия старой |
| 16 | Измеренная задержка применения, контроль квот и достижимости SLO |
| 17 | Зафиксированные сильные baseline, сценарии, horizon, порядок и правила исходов |
| 18–20 | Повторные измерения, причины поведения и честный вывод об эффекте |

## Матрица покрытия спецификации

| Раздел спецификации | Реализующие задачи | Доказательство готовности |
| --- | --- | --- |
| 1–4: сохранениеV1, причины, scope | 1,6,9,10,15 | Schema1/legacy regression, opt-in V2, новый проект не создаётся |
| 5–7: R/C/A, safety, single owner | 6–10 | Pure tests, real admission, MinISR, cleanup/ownership tests |
| 8: SLO, snapshots, planned barriers, early signals | 2–7 | Source tests, cross-repo fixture, repeated/late-cohort tests |
| 9: начальные настройки и статусы | 1,6,7,16,17 | Exact pilot defaults, именованная freeze revision |
| 10: STARTUP/TRACKING/probes/conflict/stale | 6,7,15,19 | Fake-clock scenarios и targeted evidence |
| 11: partial/read-back/generation/restore | 8–10,15 | Controlled futures, one-write assertion, stop/restart/409 |
| 12: schema/config/API/UI | 1,2,4,9,10,14 | JSON compatibility, hashes, одинаковый UI/CLI payload |
| 13.1–13.4: quotas/control/pilot/H/data | 11,12,15–17 | Паспорт, no-recovery, step response, commonH/drain |
| 13.5: methods/repeats/risk | 17–19 | Immutable paired order,6×4×5 при admission, risk pairs |
| 14: metrics and interpretation | 13,18,20 | Hand-checkable fixtures, missing/censored outcomes, paired plots |
| 15: automated/system tests | 1–15,17–20 | RED/PASS cycles, regression and acceptance reports |
| 16: memory/time/platform/cleanup NFR | 3–5,8,9,11,15,18 | Bounded retention, no-I/O policy timing, lifecycle verification |
| 17: technical/research criteria | 15–20 | Separate acceptance matrix and hypothesis conclusion |
| 18–19: source provenance/decisions | 17,20 | Ссылки на research/bib, сохранённый протокол, пользователь владеет Git |

## Самопроверка плана перед передачей

- [x] План относится к существующей V2-спеке; старый15-задачный план не заменён.
- [x] Создание веток, commits и публикация не включены; каждый Task заканчивается проверкой и отчётом.
- [x] У каждого Task есть файлы, зависимости, входные/выходные интерфейсы, RED/PASS и проверяемый результат.
- [x] Вспомогательные production/test API названы в задаче их введения; HTTP/JSON-контракт общий для двух независимых сборок.
- [x] Snapshot freshness, planned barrier, apply/effect, requested/applied и phase/admission не смешаны.
- [x] Пилот/настройка отделены от frozen final; старые36 не примешиваются.
- [x] No-recovery, H, cohort drain, сильный baseline, failures/TIMEOUT, risk pairs и обязательные targeted checks имеют задачи.
- [x] Не гарантируется преимущество до измерений; disk-unavailable и partial coverage не маскируются успешными случаями.

## Передача к исполнению

Сначала выполнять **Task1 новой V2-серии**. Рекомендуемая рабочая единица — одна задача с отчётом, затем следующая. Для совместимых веток/submodule следовать явному указанию пользователя; самостоятельно их не создавать.

Возможны последовательное исполнение через executing-plans в текущем чате и исполнение с отдельными агентами через subagent-driven-development, если пользователь выберет этот вариант и соответствующий скилл доступен. Этот документ не начинает ни один вариант автоматически.

## Уточнения при реализации 29 ноября 2026 года

- Пользователь разрешил создание общей ветки; в основном репозитории создана `coordinated-recovery-v2`. Запрет коммитов и push сохраняется.
- Task1 включает совместимое чтение старых JSON результатов: отсутствующие `spec.measurement` и `spec.recovery.control` восстанавливаются как null только для schema1. Строгая десериализация остальных полей сохранена.
- До готовности Task10–11 `ExperimentCoordinator.start` явно отклоняет выполнение schema2 до любых воздействий. Чтение и проверка её конфигурации работают. **В Task11 снять этот временный запрет только после проверенной интеграции протокола и общего H**, иначе новый режим может незаметно исполняться старым клиентом.
- В `ControlStatusV2` добавлен отдельный `observationBarrier` последним компонентом record; прежний конструктор сохранён. Это соответствует §12 спецификации и сохраняет предыдущую подтверждённую barrier при новом неподтверждённом действии.
- В `ObservationSnapshotV2` добавлен список `qualityFlags` последним компонентом; прежний конструктор сохранён. В Task5 проверять наличие/семантику поля: потеря нужных наблюдений не может выглядеть достаточной здоровой статистикой.
- В Task3 `PendingRequestTracker.peek(nowNanos)` читает count/age, не расходуя новые пересечения; `sample` вызывается только при закрытии epoch. Граница -1 означает отсутствие barrier и включает запросы, запланированные в момент0.
- Epoch имеет номинальный период2с и фактические монотонные границы закрытия, которые могут отличаться из-за планирования. Длительность не подменяется вымышленной сеткой; EWMA использует фактическое elapsed.


## Состояние реализации после проверки 29 ноября 2026 года

Tasks1–4 выполнены и проверены. Все три модуля пересобраны с --rerun-tasks; итог тестов и XML сохранены в C:/diplom/results/coordinated-v2/implementation-2026-11-29/. Документация каждой задачи — в C:/diplom/docs/implementation/. Следующая невыполненная задача — Task5: асинхронные наблюдения и независимый сбор прогресса в Cruise Control. Новый регулятор и запуск schema2 в Runner пока не включены. Git-коммиты, staging и push не выполнялись.

Для последующей сравнительной серии отделять окно наблюдения контроллера от окна итоговой оценки SLO: LEGACY_AIMD сохраняет свои настраиваемые интервалы, а внешняя оценка должна использовать одинаковое замороженное окно и H для всех методов. В Task13 при различии окон источников пересчитывать общие SLO-окна из сырых запросов, не сравнивать неодинаково сглаженные p99.

Итог проверок Tasks1–4:327тестов,326PASS,0failures/0errors,1пропущенная opt-in физическая Docker-проверка. Явное полеqualityFlags в общем fixture дополнительно проверено35тестами common-model. Контрольные эталоны/hash не изменены этим полем.

## Проверенный срез 1 декабря 2026 года

Tasks9–11 реализованы и проверены автоматическими тестами. CC targeted gate:
207 PASS с Checkstyle/SpotBugs main/test; общий Java gate после Tasks12–14:
398 тестов,397 PASS,0 failures/errors,1 opt-in Docker skip. Python анализ:
45 PASS; совместный прогон аналитики, аудита/квот, ресурсов и acceptance checker:
104 PASS на зафиксированном срезе. UI Node:12 PASS. Доказательства и
ограничения приведены в docs/implementation/v2-task-09…14 и results/coordinated-v2/.

Task12: реализованы audit/quota restore, параметризованные данные, client.id,
producer passport/diagnostics и выбор live-write topic/partition IDs. Физические
quota audit, калибровка и чтение live-write на стенде ещё не выполнены, поэтому
соответствующие пункты открыты. brokerRoutingVerified не выставляется по unit-test.

Task13: общие H-интегралы, два request denominator, source-age cutoff и
синтетический пример Java/Python проверены. Отдельные transport/overhead/noise
счётчики остаются unknown до реального инструмента и определения метрики;
они не подменяются числом решений. Task14 UI/CLI проверен автоматически;
настоящая browser acceptance относится к Task15.

Task15 начат: проверка decision≠apply≠effect, независимые replay traces,
bounded admission ledger и системный driver. Полный CC suite запущен отдельно;
реальные Kafka/browser cases и повторная cleanup пока не объявлены PASS.
Финальная сравнительная матрица не запущена. Staging, commit и push не выполнялись.

## Завершение Tasks 1–15: 23 декабря 2026 года

Все пункты Tasks 1–15 выполнены. Tasks 16–20 не запускались. Task 12 закрыт
независимым пересчётом физических измерений, квот и live-write routing;
Task 13 дополнен реальным API-инструментированием, post-cleanup артефактом
и расчётами дополнительных метрик. Task 15 повторно проверен на новой сборке.

Текущая полная регрессия CC:1446 тестов,1445 PASS/1 прежний SKIP,0 failures/errors,
Checkstyle main/test чистые. Platform434 теста:433 PASS/1 прежний SKIP.
13 новых тестов в каждой сборке добавлены к прежним наборам без удаления случаев.
Аналитика 125 PASS, инфраструктура 437 PASS/8 Windows POSIXskip плюс 11 PASS в реальной WSL,
Node UI12 PASS. Все 11 технических случаев перепроверены по первичным архивам,
с сохранением исходных JAR/окружений; они не переобозначены как новые прогоны.
Итог: docs/implementation/v2-tasks-01-15-status.md и
results/coordinated-v2/tasks12-15-closure-2026-12-23/closure-summary.json.

Прежние неуспешные попытки, исходный legacy metadata timeout и OWNERSHIP_LOST
сохранены; их причины не объявляются установленными. Технический PASS
не доказывает преимущество метода. Сравнительные опыты относятся к следующим
задачам. Staging, commits, push и изменение веток не выполнялись.
