# Adaptive Replica Recovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Создать воспроизводимый стенд и реализацию метода, который во время восстановления реплик Kafka адаптирует replication throttle по пользовательскому SLO, не допускает остановки прогресса и выбирает порядок ещё не запущенных перемещений по риску доменов отказа.

**Architecture:** Метод работает внутри fork Cruise Control и вызывается из существующего цикла проверки прогресса `Executor`. Внешние Java-приложения создают пользовательскую нагрузку, управляют жизненным циклом эксперимента, ресурсными ограничениями и UI; все результаты одного запуска сохраняются в отдельный файловый каталог.

**Tech Stack:** Java 17, Gradle Kotlin DSL, Spring Boot 3.5.6, Apache Kafka 4.0.0 в KRaft-режиме, fork Cruise Control `main`, Docker Compose в WSL2, Thymeleaf, Chart.js, Prometheus, JMX Exporter, JUnit 5, AssertJ, Mockito, WireMock, Testcontainers, Jackson YAML, HdrHistogram.

**Spec:** `docs/superpowers/specs/2026-09-10-adaptive-replica-recovery-design.md`

## Global Constraints

- Рабочая среда — WSL2 на одном физическом ПК; оркестрация — Docker Compose без Kubernetes.
- Версия Java для собственных приложений и fork Cruise Control — 17.
- Версия Kafka стенда — 4.0.0, совпадающая с `kafkaVersion` актуального upstream Cruise Control на дату составления плана.
- Для разработки используются четыре брокера; итоговый доменный эксперимент использует шесть брокеров и три логических домена.
- Основной SLO — p99 задержки записи; доля ошибок — дополнительное ограничение.
- Первая управляющая политика — AIMD с интервалом 10 секунд и окном метрик 60 секунд.
- UI доступен только на localhost; UI и скрипты используют один REST API Runner.
- Одновременно выполняется не более одного эксперимента.
- Все параметры нагрузки, метода и стенда задаются YAML с `schemaVersion: 1`.
- Результаты хранятся в файлах; база данных не используется.
- Изменение порядка применяется только к задачам со статусом `PENDING`; выполняемые перемещения не прерываются.
- На всех путях завершения Runner выполняет идемпотентную очистку стенда.
- Пользователь запретил Git-коммиты. План не содержит команд создания или публикации коммитов. После каждой задачи используется тестовая контрольная точка.
- Не создавать и не переключать Git-ветки за пользователя без его прямого запроса. Не добавлять префикс `codex/` к предлагаемым названиям веток. Если скилл требует отдельную ветку, а пользователь её не подготовил, сообщить об этом до реализации; самостоятельно ветку не создавать.
- После каждой задачи сохранять отчёт о реализации и фактических проверках в `docs/implementation/task-NN-<краткое-название>.md`, обновляя список в `docs/implementation/README.md`. Журналы и исходные результаты экспериментов хранить в `docs/experiments/` со ссылкой из отчёта.

## Scope and execution order

Спецификация охватывает несколько подсистем. Они собраны в один план по прямой зависимости: сначала общий контракт и базовый стенд, затем генератор и Runner, после них изменения Cruise Control, а в конце интеграция и экспериментальная серия. Каждая задача создаёт самостоятельно проверяемый результат и может быть остановлена на ревью без потери работоспособности предыдущих задач.

```text
Task 1  contracts/build
   ├── Task 2  base Kafka + Cruise Control lab
   ├── Task 3  load scheduling engine
   │      └── Task 4  load metrics + HTTP API
   └── Task 5  result store + state machine
          └── Task 6  orchestration API
                 └── Task 7  UI + scripts

Task 2 ── Task 8 monitoring
Task 2 ── Task 9 resource/fault control

Task 4 ── Task 10 Cruise Control contracts/config
             └── Task 11 HTTP SLO + AIMD
                    └── Task 12 dynamic throttle integration
                           └── Task 13 risk-aware ordering

Tasks 6–13 ── Task 14 end-to-end acceptance
Task 14 ───── Task 15 experimental campaign and analysis
```

### Recommended nine-month calendar

| Month | Tasks | Demonstrable result at the checkpoint |
|---:|---|---|
| 1 | 1–2 | Four-broker Kafka stand, upstream Cruise Control and repeatable fixed-throttle recovery |
| 2 | 3–4 | Open-loop load generator, raw observations and independently recalculable p99 |
| 3 | 5–7 | One YAML starts, displays, stops and stores a complete experiment through UI or script |
| 4 | 8–9 | Observable and calibrated network, disk and CPU profiles with controlled faults and cleanup |
| 5 | 10–11 | Unit-tested controller contracts, HTTP SLO input, AIMD, stale mode and progress guard |
| 6 | 12 | Throttle changes inside one Cruise Control execution and is visible through the status endpoint |
| 7 | 13 | Pending recovery tasks are reordered by domain risk; positive and negative controls differ as expected |
| 8 | 14 | All acceptance scenarios and automated regression checks pass |
| 9 | 15 | Randomized repeated campaign, statistical tables, plots and documented applicability limits |

The end of each month is a scope gate: the artifact in the third column must be reproducible before moving to the next group. The final experimental matrix starts only after Task 14 passes, so debugging the stand does not consume the measurement month.

## File map

### Main project

```text
experiment-platform/
├── settings.gradle.kts
├── build.gradle.kts
├── gradlew
├── gradlew.bat
├── gradle/wrapper/gradle-wrapper.jar
├── gradle/wrapper/gradle-wrapper.properties
├── gradle/libs.versions.toml
├── common-model/
│   ├── build.gradle.kts
│   └── src/{main,test}/java/ru/nsu/replicarecovery/model/
├── load-generator/
│   ├── build.gradle.kts
│   └── src/{main,test}/java/ru/nsu/replicarecovery/load/
└── experiment-runner/
    ├── build.gradle.kts
    └── src/{main,test}/

infrastructure/
├── docker-compose.yml
├── .env.example
├── kafka/server.properties.template
├── cruise-control/{Dockerfile,cruisecontrol.properties,capacity.json}
├── monitoring/{prometheus.yml,jmx-kafka.yml,jmx-cruise-control.yml}
├── profiles/*.yaml
├── scenarios/*.yaml
├── scripts/*.sh
└── tests/*.sh

analysis/
├── requirements.txt
├── build_dataset.py
├── calculate_metrics.py
├── plot_results.py
└── tests/
```

### Cruise Control fork

```text
cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/
├── config/constants/ExecutorConfig.java                         # новые параметры метода
├── executor/Executor.java                                       # вызов контроллера в progress loop
├── executor/ReplicationThrottleHelper.java                      # смена rate без остановки execution
├── executor/recovery/
│   ├── ControlAction.java
│   ├── ConstraintState.java
│   ├── ControlInput.java
│   ├── ControlDecision.java
│   ├── SloMetrics.java
│   ├── SloMetricsProvider.java
│   ├── HttpSloMetricsProvider.java
│   ├── RecoveryProgressSnapshot.java
│   ├── RecoveryProgressSampler.java
│   ├── ThrottleControlPolicy.java
│   ├── AimdThrottleControlPolicy.java
│   ├── RecoveryControlState.java
│   └── RecoveryController.java
└── executor/strategy/
    ├── RecoveryRiskLevel.java
    ├── RecoveryTaskContext.java
    ├── RecoveryRiskPolicy.java
    ├── DomainAwareRecoveryRiskPolicy.java
    └── RiskAwareReplicaMovementStrategy.java
```

Тесты fork размещаются в зеркальных пакетах под `cruise-control/cruise-control/src/test/java`.

## Verified upstream anchors

- Upstream задаёт `kafkaVersion=4.0.0` в [`gradle.properties`](https://github.com/cruise-control-for-kafka/cruise-control/blob/main/gradle.properties).
- План закреплён на upstream revision [`ad687d1cddcc735636195ae1945a8e0ccb9c48d9`](https://github.com/cruise-control-for-kafka/cruise-control/commit/ad687d1cddcc735636195ae1945a8e0ccb9c48d9).
- Статический `default.replication.throttle` объявлен в [`ExecutorConfig.java`](https://github.com/cruise-control-for-kafka/cruise-control/blob/main/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/config/constants/ExecutorConfig.java).
- Текущий путь выполнения создаёт `ReplicationThrottleHelper`, вызывает `setThrottles`, ждёт прогресс и затем вызывает `clearThrottles` в [`Executor.java`](https://github.com/cruise-control-for-kafka/cruise-control/blob/main/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/Executor.java#L1511-L1550).
- Мотивация динамического ограничения зафиксирована в [issue #2366](https://github.com/cruise-control-for-kafka/cruise-control/issues/2366).

---

### Task 1: Общие контракты и сборка Java-платформы

**Files:**
- Create: `README.md`
- Create: `.gitignore`
- Create: `experiment-platform/settings.gradle.kts`
- Create: `experiment-platform/build.gradle.kts`
- Create: `experiment-platform/gradlew`
- Create: `experiment-platform/gradlew.bat`
- Create: `experiment-platform/gradle/wrapper/gradle-wrapper.jar`
- Create: `experiment-platform/gradle/wrapper/gradle-wrapper.properties`
- Create: `experiment-platform/gradle/libs.versions.toml`
- Create: `experiment-platform/common-model/build.gradle.kts`
- Create: `experiment-platform/load-generator/build.gradle.kts`
- Create: `experiment-platform/experiment-runner/build.gradle.kts`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/ExperimentSpec.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/SloSpec.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/LoadMode.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/LoadSpec.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/LoadSegment.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/RecoverySpec.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/ResourceSpec.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/ResourceProfileChange.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/FaultAction.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/FaultSpec.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/ExperimentSpecValidator.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/ControlSettingsSnapshot.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/LoadMetricsSnapshot.java`
- Create: `experiment-platform/common-model/src/main/java/ru/nsu/replicarecovery/model/ExperimentState.java`
- Create: `experiment-platform/common-model/src/test/java/ru/nsu/replicarecovery/model/Fixtures.java`
- Test: `experiment-platform/common-model/src/test/java/ru/nsu/replicarecovery/model/ExperimentSpecValidatorTest.java`

**Interfaces:**
- Consumes: утверждённую YAML-структуру из спецификации.
- Produces: `ExperimentSpec`, `SloSpec`, `LoadSpec`, `LoadSegment`, `RecoverySpec`, `ResourceSpec`, `FaultSpec`, `LoadMetricsSnapshot`, `ExperimentState`, `ExperimentSpecValidator.validate(ExperimentSpec)`.

- [x] **Step 1: Создать Gradle multi-project build**

`settings.gradle.kts` должен включать три модуля:

```kotlin
rootProject.name = "adaptive-replica-recovery"
include("common-model", "load-generator", "experiment-runner")
```

В version catalog закрепить Java 17, Spring Boot 3.5.6, HdrHistogram 2.2.2, WireMock 3.13.1 и Testcontainers 1.21.3. В корневом build применить JUnit Platform ко всем подпроектам.

Создать wrapper один раз:

```bash
cd /mnt/c/diplom/experiment-platform
gradle wrapper --gradle-version 8.14.3
```

Корневой `README.md` содержит требования WSL2/Docker/Java 17, команды `lab-up`, `run-experiment`, `stop-experiment`, `lab-down` и ссылки на спецификацию и этот план. `.gitignore` исключает `results/*`, `.gradle`, `build`, IDE-файлы и большие calibration outputs; `docs/experiments/example-result` разрешается отдельным negate-rule.

- [x] **Step 2: Написать падающий тест валидации**

```java
@Test
void rejectsUnknownSchemaVersion() {
  ExperimentSpec spec = Fixtures.validSpecWithSchemaVersion(2);

  assertThatThrownBy(() -> new ExperimentSpecValidator().validate(spec))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessage("Unsupported schemaVersion: 2");
}

@Test
void rejectsThrottleOutsideBounds() {
  ExperimentSpec spec = Fixtures.validSpecWithInitialThrottleMiBps(101);

  assertThatThrownBy(() -> new ExperimentSpecValidator().validate(spec))
      .hasMessage("initialThrottleMiBps must be between minThrottleMiBps and maxThrottleMiBps");
}
```

`Fixtures` создаёт полные валидные records через методы `validSpecWithSchemaVersion(int)` и `validSpecWithInitialThrottleMiBps(long)`. Production records не получают искусственные `with...` methods.

- [x] **Step 3: Запустить тест и подтвердить ожидаемое падение**

Run from WSL:

```bash
cd /mnt/c/diplom/experiment-platform
./gradlew :common-model:test --tests '*ExperimentSpecValidatorTest'
```

Expected: compilation fails because `ExperimentSpec` and validator do not exist.

- [x] **Step 4: Реализовать неизменяемые records и validator**

Основная сигнатура:

```java
public record ExperimentSpec(
    int schemaVersion,
    String name,
    Duration timeout,
    long seed,
    SloSpec slo,
    LoadSpec load,
    RecoverySpec recovery,
    ResourceSpec resources,
    FaultSpec fault) {
}

public record SloSpec(
    double produceP99Ms,
    double maxErrorRate,
    Duration maxViolationTime,
    double maxViolationAreaMsSeconds) {
}

public enum LoadMode { CONSTANT, STEP, BURST, SCHEDULED }

public record LoadSegment(Duration duration, long requestsPerSecond) {
}

public record LoadSpec(
    LoadMode mode,
    int messageSizeBytes,
    List<LoadSegment> schedule) {
}

public record RecoverySpec(
    String throttlePolicy,
    boolean adaptiveThrottleEnabled,
    boolean riskOrderingEnabled,
    long initialThrottleMiBps,
    long minThrottleMiBps,
    long maxThrottleMiBps,
    long additiveStepMiBps,
    long maxChangeMiBps,
    double multiplicativeDecrease,
    Duration controlInterval,
    Duration metricsWindow,
    Duration staleGrace,
    long safeFallbackThrottleMiBps,
    double healthySloRatio,
    int healthyWindows,
    long minimumObservations,
    Duration cooldown,
    long progressFloorMiBps,
    long minProgressMiBps,
    int noProgressWindows,
    int requiredCopies,
    int requiredDomains) {
}

public record ResourceProfileChange(Duration at, String profile) {
}

public record ResourceSpec(
    String profile,
    List<ResourceProfileChange> schedule) {
}

public enum FaultAction {
  STOP_BROKER, KILL_BROKER, RESTART_BROKER,
  ISOLATE_BROKER, ISOLATE_DOMAIN,
  LIMIT_NETWORK, ADD_LATENCY, ADD_PACKET_LOSS, LIMIT_DISK
}

public record FaultSpec(FaultAction action, String target, Duration at) {
}

public final class ExperimentSpecValidator {
  public void validate(ExperimentSpec spec) {
    if (spec.schemaVersion() != 1) {
      throw new IllegalArgumentException("Unsupported schemaVersion: " + spec.schemaVersion());
    }
    if (spec.recovery().initialThrottleMiBps() < spec.recovery().minThrottleMiBps()
        || spec.recovery().initialThrottleMiBps() > spec.recovery().maxThrottleMiBps()) {
      throw new IllegalArgumentException(
          "initialThrottleMiBps must be between minThrottleMiBps and maxThrottleMiBps");
    }
  }
}
```

Validator также отклоняет пустое имя, неположительные timeout/RPS/message size, SLO p99 `<= 0`, error rate вне `[0,1]`, AIMD factor вне `(0,1)`, неположительные интервалы, отрицательные offsets, неупорядоченное расписание ресурсов, minimum observations `< 1`, safe fallback вне min/max и неизвестные enum-значения. Jackson настраивается с `FAIL_ON_UNKNOWN_PROPERTIES=true`, поэтому неизвестное поле YAML также отклоняется на этапе `VALIDATING`.

- [x] **Step 5: Реализовать общий снимок нагрузки**

```java
public record LoadMetricsSnapshot(
    Instant windowStart,
    Instant windowEnd,
    Instant generatedAt,
    long requestCount,
    Double p50Ms,
    Double p95Ms,
    Double p99Ms,
    long errorCount,
    double errorRate,
    double offeredRps,
    double achievedRps,
    long bytesSent,
    long outstandingRequests,
    ControlSettingsSnapshot controlSettings) {
}

public record ControlSettingsSnapshot(
    SloSpec slo,
    RecoverySpec recovery) {
}
```

`ControlSettingsSnapshot` переносит в ответ генератора активные `SloSpec` и `RecoverySpec`. Это даёт Cruise Control значения конкретного YAML-запуска без перезапуска процесса; генератор только возвращает полученную конфигурацию и не принимает управляющих решений.

- [x] **Step 6: Запустить все тесты common-model**

```bash
./gradlew :common-model:test
```

Expected: `BUILD SUCCESSFUL`; отчёт находится в `common-model/build/reports/tests/test/index.html`.

- [x] **Step 7: Контрольная точка**

Проверить, что `./gradlew projects` показывает ровно три модуля, а `./gradlew test` проходит без обращения к Kafka или Docker.

---

### Task 2: Базовый стенд Kafka и исходного Cruise Control

**Files:**
- Create: `infrastructure/docker-compose.yml`
- Create: `infrastructure/.env.example`
- Create: `infrastructure/kafka/server.properties.template`
- Create: `infrastructure/cruise-control/Dockerfile`
- Create: `infrastructure/cruise-control/cruisecontrol.properties`
- Create: `infrastructure/cruise-control/capacity.json`
- Create: `infrastructure/scripts/lab-up.sh`
- Create: `infrastructure/scripts/lab-down.sh`
- Create: `infrastructure/scripts/create-topics.sh`
- Create: `infrastructure/tests/compose-smoke.sh`
- Create: `docs/implementation/task-02-base-kafka-cruise-control-lab.md`

**Interfaces:**
- Consumes: собранные JAR Cruise Control и Cruise Control metrics reporter.
- Produces: сети `recovery-zone-a`, `recovery-zone-b`, `recovery-zone-c`; брокеры `broker-1`…`broker-6`; адрес `localhost:9090/kafkacruisecontrol/state`; топики `recovery-data` и `recovery-control`.

- [x] **Step 1: Получить закреплённый исходный код Cruise Control**

```bash
cd /mnt/c/diplom
git clone https://github.com/cruise-control-for-kafka/cruise-control.git cruise-control
git -C cruise-control checkout ad687d1cddcc735636195ae1945a8e0ccb9c48d9
```

Эти команды получают рабочее дерево и не создают коммитов. Перед изменениями выполнить `./gradlew :cruise-control:test` и сохранить результат в `docs/implementation/task-02-base-kafka-cruise-control-lab.md`.

- [x] **Step 2: Написать smoke-check до Compose**

```bash
#!/usr/bin/env bash
set -euo pipefail
docker compose -f infrastructure/docker-compose.yml config --quiet
docker compose -f infrastructure/docker-compose.yml ps --status running broker-1 broker-2 broker-3 broker-4
curl --fail --silent http://localhost:9090/kafkacruisecontrol/state?json=true >/dev/null
docker compose -f infrastructure/docker-compose.yml exec -T broker-1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:9092 --describe --topic recovery-data
```

- [x] **Step 3: Запустить check и подтвердить падение**

```bash
cd /mnt/c/diplom
bash infrastructure/tests/compose-smoke.sh
```

Expected: fails because `docker-compose.yml` is absent.

- [x] **Step 4: Описать точную топологию Compose**

Использовать `apache/kafka:4.0.0` в KRaft-режиме. Матрица брокеров:

| Broker | node.id | Domain | External port | Compose profile |
|---|---:|---|---:|---|
| broker-1 | 1 | zone-a | 19092 | default |
| broker-2 | 2 | zone-b | 19093 | default |
| broker-3 | 3 | zone-c | 19094 | default |
| broker-4 | 4 | zone-a | 19095 | default |
| broker-5 | 5 | zone-b | 19096 | final |
| broker-6 | 6 | zone-c | 19097 | final |

Каждый брокер получает `KAFKA_BROKER_RACK`, отдельный volume и internal listener `broker-N:9092`. Контроллеры KRaft работают на брокерах 1–3. Healthcheck использует `kafka-broker-api-versions.sh`.

- [x] **Step 5: Собрать образ Cruise Control**

Dockerfile должен собирать fork через Gradle и копировать `cruise-control.jar`, зависимости и стартовый скрипт в runtime-слой. Reporter JAR монтируется или копируется в `/opt/kafka/libs` брокеров. `cruisecontrol.properties` использует internal bootstrap servers и интервал progress check 10000 ms.

- [x] **Step 6: Создать топики с воспроизводимыми параметрами**

```bash
kafka-topics.sh --bootstrap-server broker-1:9092 --create --if-not-exists \
  --topic recovery-data --partitions 24 --replication-factor 3 \
  --config min.insync.replicas=2
kafka-topics.sh --bootstrap-server broker-1:9092 --create --if-not-exists \
  --topic recovery-control --partitions 1 --replication-factor 3
```

- [x] **Step 7: Запустить четыре брокера и дождаться Cruise Control**

```bash
bash infrastructure/scripts/lab-up.sh dev
bash infrastructure/tests/compose-smoke.sh
```

Expected: four brokers are healthy, topic is described, Cruise Control state returns HTTP 200.

- [x] **Step 8: Выполнить ручной базовый rebalance**

```bash
curl --fail -X POST \
  'http://localhost:9090/kafkacruisecontrol/rebalance?dryrun=false&json=true&replication_throttle=10485760&reason=baseline'
```

Записать команду, User-Task-ID, начальное и конечное состояние в `docs/implementation/task-02-base-kafka-cruise-control-lab.md`.

- [x] **Step 9: Контрольная точка**

Запустить `lab-down.sh`, затем `lab-up.sh dev` и повторить smoke-check. Оба цикла должны проходить без ручного удаления volumes или сетей.

Фактический результат Task 2: все девять шагов завершены. Протокол — `docs/implementation/task-02-base-kafka-cruise-control-lab.md`, доказательства — `docs/experiments/task2-evidence/`. Исходные тесты проверены полным запуском и полным повтором Docker-зависимого ExecutorTest после настройки Testcontainers: 1121 PASS, 1 upstream @Ignore. Неуспешный запуск из-за отсутствовавшего Docker socket и успешный повтор сохранены раздельно. Финальный smoke прошёл, четыре брокера и Cruise Control здоровы, запущенный commit совпадает с закреплённым.

---

### Task 3: Ядро open-loop генератора нагрузки

**Files:**
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/LoadGeneratorApplication.java`
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/core/RateSchedule.java`
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/core/LoadCommand.java`
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/core/MessagePublisher.java`
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/core/OpenLoopLoadEngine.java`
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/kafka/KafkaMessagePublisher.java`
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/metrics/RequestObservation.java`
- Test: `experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/core/RateScheduleTest.java`
- Test: `experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/core/OpenLoopLoadEngineTest.java`

**Interfaces:**
- Consumes: `LoadSpec` and `LoadSegment` from common-model.
- Produces: `RateSchedule.targetRps(Duration)`, `OpenLoopLoadEngine.start(LoadCommand)`, `OpenLoopLoadEngine.stop()`, callback `RequestObservation` for every completed send.

- [x] **Step 1: Написать падающие тесты расписания**

```java
@Test
void switchesRateAtStepBoundary() {
  RateSchedule schedule = RateSchedule.of(List.of(
      new LoadSegment(Duration.ofSeconds(30), 100),
      new LoadSegment(Duration.ofSeconds(60), 250)));

  assertThat(schedule.targetRps(Duration.ofSeconds(29))).isEqualTo(100);
  assertThat(schedule.targetRps(Duration.ofSeconds(30))).isEqualTo(250);
  assertThat(schedule.isFinished(Duration.ofSeconds(90))).isTrue();
}
```

- [x] **Step 2: Запустить тест и подтвердить падение**

```bash
./gradlew :load-generator:test --tests '*RateScheduleTest'
```

Expected: compilation fails because `RateSchedule` is absent.

- [x] **Step 3: Реализовать расписания CONSTANT, STEP, BURST и SCHEDULED**

```java
public interface RateSchedule {
  long targetRps(Duration elapsed);
  boolean isFinished(Duration elapsed);

  static RateSchedule of(List<LoadSegment> segments) {
    return new SegmentRateSchedule(List.copyOf(segments));
  }
}
```

Все четыре режима компилируются в список сегментов. BURST состоит из base-сегмента, burst-сегмента и возврата к base. Это исключает отдельную исполнительную логику для каждого режима.

Одновременно зафиксировать вход двигателя и формат результата одной отправки:

```java
public record LoadCommand(LoadSpec load, long seed) {
}

public record RequestObservation(
    Instant completedAt,
    long sequence,
    long latencyMicros,
    boolean success,
    String errorClass,
    int bytes) {
}
```

- [x] **Step 4: Написать падающий тест open-loop поведения**

Использовать fake clock и publisher, который завершает send через 200 ms. За одну виртуальную секунду при target 100 RPS должно быть запланировано 100 отправок независимо от latency.

```java
assertThat(fakePublisher.submittedCount()).isEqualTo(100);
assertThat(engine.outstandingRequests()).isGreaterThan(0);
```

- [x] **Step 5: Реализовать `OpenLoopLoadEngine`**

Использовать один scheduler для выдачи разрешений и отдельные async callbacks Kafka producer. Дедлайн следующего сообщения вычислять от времени старта, а не от завершения предыдущего send. При stop прекратить новые send, дождаться outstanding requests не более 10 секунд и затем закрыть producer.

- [x] **Step 6: Реализовать Kafka publisher**

Producer settings:

```properties
acks=all
enable.idempotence=true
compression.type=none
linger.ms=0
delivery.timeout.ms=30000
```

Key включает seed и последовательный номер, payload создаётся один раз на заданный размер и копируется в `ProducerRecord`.

- [x] **Step 7: Контрольная точка**

```bash
./gradlew :load-generator:test
```

Expected: schedule boundary, open-loop submission, stop timeout and deterministic payload tests pass.

Фактический результат Task 3: все семь шагов выполнены. Реализованы расписание, open-loop движок, Kafka publisher и точка входа приложения. Прошли 20 новых тестов; восемь тестов common-model подтверждены UP-TO-DATE. Команда test :load-generator:bootJar завершилась BUILD SUCCESSFUL. Отчёт — docs/implementation/task-03-open-loop-load-generator.md; XML и журнал — docs/experiments/task3-evidence/. HTTP API, CSV и живой Kafka-прогон генератора относятся к Task 4. Git-коммиты не создавались.

---

### Task 4: Метрики и HTTP API генератора

**Files:**
- Modify: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/metrics/RequestObservation.java`
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/metrics/SlidingLatencyWindow.java`
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/metrics/LoadMetricsService.java`
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/storage/RawRequestLog.java`
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/web/LoadStartRequest.java`
- Create: `experiment-platform/load-generator/src/main/java/ru/nsu/replicarecovery/load/web/LoadController.java`
- Create: `experiment-platform/load-generator/src/main/resources/application.yml`
- Create: `infrastructure/scenarios/load-smoke.json`
- Test: `experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/metrics/SlidingLatencyWindowTest.java`
- Test: `experiment-platform/load-generator/src/test/java/ru/nsu/replicarecovery/load/web/LoadControllerTest.java`

**Interfaces:**
- Consumes: observations from `OpenLoopLoadEngine`; `LoadStartRequest(LoadSpec load, SloSpec slo, RecoverySpec recovery, long seed)` from HTTP.
- Produces: `POST /api/load/start`, `POST /api/load/stop`, `GET /api/load/status`, `GET /api/load/metrics/current`, `GET /api/load/metrics`.

- [x] **Step 1: Написать тест перцентилей и ошибок**

```java
@Test
void calculatesWindowSnapshot() {
  Instant end = Instant.parse("2026-09-10T10:01:00Z");
  SlidingLatencyWindow window = new SlidingLatencyWindow(Duration.ofSeconds(60));
  for (int ms = 1; ms <= 100; ms++) {
    window.record(new RequestObservation(end.minusSeconds(1), ms, ms == 100, 1024));
  }

  LoadMetricsSnapshot snapshot = window.snapshot(end, 100, 4);
  assertThat(snapshot.p99Ms()).isBetween(98.0, 100.0);
  assertThat(snapshot.errorRate()).isEqualTo(0.01);
  assertThat(snapshot.requestCount()).isEqualTo(100);
}
```

- [x] **Step 2: Реализовать окно через HdrHistogram**

Хранить 60 односекундных buckets. Snapshot объединяет только buckets с timestamp внутри `[end - window, end]`. Пустое окно возвращает `requestCount=0` и `null` для перцентилей, чтобы Cruise Control мог отличить отсутствие данных от нулевой задержки и корректно сериализовать JSON.

- [x] **Step 3: Реализовать сырой журнал**

Формат CSV:

```text
timestampEpochMs,sequence,latencyMicros,success,errorClass,bytes
```

Запись выполняется одним buffered writer; flush — раз в секунду и при stop. Ошибка записи переводит status генератора в `FAILED` и запрещает продолжать опыт без измеримых данных.

- [x] **Step 4: Написать MVC-тест API**

```java
mockMvc.perform(get("/api/load/metrics/current"))
    .andExpect(status().isOk())
    .andExpect(jsonPath("$.windowStart").exists())
    .andExpect(jsonPath("$.p99Ms").isNumber())
    .andExpect(jsonPath("$.errorRate").isNumber())
    .andExpect(jsonPath("$.controlSettings.slo.produceP99Ms").isNumber())
    .andExpect(jsonPath("$.controlSettings.recovery.additiveStepMiBps").isNumber());
```

- [x] **Step 5: Реализовать controller и конфликт запуска**

`POST /api/load/start` возвращает `202 Accepted`. Повторный start при `RUNNING` возвращает `409 Conflict`. Stop является идемпотентным и возвращает текущее конечное состояние.

`LoadController` валидирует `LoadStartRequest`, сохраняет `new ControlSettingsSnapshot(slo, recovery)` в `LoadMetricsService` и передаёт двигателю только `new LoadCommand(load, seed)`. Поэтому каждый metrics response содержит настройки именно активного запуска, а двигатель нагрузки не зависит от управляющего алгоритма.

- [x] **Step 6: Проверить API на живом Kafka**

```bash
./gradlew :load-generator:bootRun
curl --fail -X POST -H 'Content-Type: application/json' \
  --data-binary @/mnt/c/diplom/infrastructure/scenarios/load-smoke.json \
  http://localhost:8081/api/load/start
curl --fail http://localhost:8081/api/load/metrics/current
curl --fail -X POST http://localhost:8081/api/load/stop
```

Expected: request count grows, p99 is finite, raw CSV exists.

- [x] **Step 7: Контрольная точка**

Пересчитать p99 из raw CSV отдельным тестом и сравнить с endpoint с допуском 1 ms.

Фактический результат Task 4: все семь шагов выполнены. Реализованы скользящее окно, CSV и пять HTTP endpoints. В актуальных отчётах 55 тестов без ошибок и пропусков; test :load-generator:bootJar — BUILD SUCCESSFUL. Проверен живой Kafka-сценарий 100 → 250 сообщений/с, конфликт запуска, завершение, stop/restart и независимый пересчёт CSV. Финальный JAR: 5250 попыток, 5137 успешных, 113 ошибок; разница p99 API/CSV 0,039 мс. Отчёт — docs/implementation/task-04-load-metrics-and-http-api.md; XML и результаты — docs/experiments/task4-evidence/. Уточнения плана: точные миллисекундные границы требуют до 61 секундного блока для окна 60 с; stop при незавершённой очистке отвечает 202. Коммиты не создавались.

---

### Task 5: Файловые результаты и автомат состояний Runner

**Files:**
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/ExperimentRunnerApplication.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/config/ExperimentSpecLoader.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/domain/ExperimentOutcome.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/domain/ExperimentRecord.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lifecycle/ExperimentStateMachine.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/results/ExperimentResultStore.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/results/FileExperimentResultStore.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/results/ExperimentMetricRow.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/results/SummaryCalculator.java`
- Test: `experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/lifecycle/ExperimentStateMachineTest.java`
- Test: `experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/results/FileExperimentResultStoreTest.java`

**Interfaces:**
- Consumes: `ExperimentSpec`, metrics and decisions.
- Produces: `ExperimentStateMachine.transition`, `ExperimentResultStore.create`, `appendMetric`, `appendDecision`, `appendEvent`, `finish`.

- [x] **Step 1: Написать таблицу допустимых переходов как parameterized test**

```java
@MethodSource("validTransitions")
@ParameterizedTest
void acceptsValidTransition(ExperimentState from, ExperimentState to) {
  assertThatCode(() -> machine.transition(from, to)).doesNotThrowAnyException();
}

static Stream<Arguments> validTransitions() {
  return Stream.of(
      arguments(CREATED, VALIDATING), arguments(VALIDATING, PREPARING),
      arguments(PREPARING, WARMING_UP), arguments(WARMING_UP, RUNNING),
      arguments(RUNNING, STOPPING), arguments(STOPPING, CLEANING_UP),
      arguments(CLEANING_UP, COMPLETED), arguments(CLEANING_UP, FAILED),
      arguments(CLEANING_UP, CANCELLED));
}
```

Добавить отрицательный тест `RUNNING → COMPLETED`.

- [x] **Step 2: Реализовать state machine и outcome**

Ошибка сохраняет `plannedOutcome=FAILED`, затем переводит execution state в `CLEANING_UP`; конечный `FAILED` устанавливается после попытки очистки. Ручная остановка аналогично использует `plannedOutcome=CANCELLED`.

`ExperimentSpecLoader` сначала читает YAML в Jackson `JsonNode`, проверяет `schemaVersion`, добавляет документированные defaults для необязательных полей `RecoverySpec` и пустое расписание ресурсов, затем преобразует узел в immutable records и вызывает `ExperimentSpecValidator`. Нормализованный полный объект сохраняется в `experiment.json`; поэтому старые краткие YAML из спецификации остаются валидными, а реальный запуск всегда содержит все использованные параметры.

- [x] **Step 3: Написать тест полного каталога результата**

После `create` и `finish` assert должен находить ровно:

```text
experiment.json
metrics.csv
decisions.jsonl
events.log
summary.json
```

- [x] **Step 4: Реализовать атомарную файловую запись**

`experiment.json` и `summary.json` сначала писать в `.tmp`, затем заменять через `Files.move(..., ATOMIC_MOVE, REPLACE_EXISTING)`. Append-файлы защищать одним lock на experiment ID. Каждая строка decisions и events содержит UTC timestamp.

- [x] **Step 5: Реализовать расчёт summary**

Перед расчётом каждая poll-итерация формирует одну строку:

```java
public record ExperimentMetricRow(
    Instant timestamp,
    Double produceP99Ms,
    double errorRate,
    double offeredRps,
    double achievedRps,
    long throttleBytesPerSecond,
    long remainingBytes,
    long progressBytesPerSecond,
    int criticalPartitions,
    boolean safeState,
    Double brokerCpuPercent,
    Double brokerNetworkOutBytesPerSecond,
    Double brokerDiskWriteBytesPerSecond) {
}
```

`SummaryCalculator` вычисляет p99, error rate, время и площадь превышения SLO, полное время, time-to-safe, critical partition-seconds, min/max/mean throttle и причину завершения. Отсутствующие вспомогательные resource values остаются `null` и не превращаются в нули.

- [x] **Step 6: Реализовать восстановление после рестарта Runner**

При старте просканировать каталоги без конечного состояния, записать событие `RUNNER_RESTART_DETECTED`, выполнить cleanup через порт `LabController`, затем завершить их как `FAILED` с reason `RUNNER_RESTART`.

- [x] **Step 7: Контрольная точка**

```bash
./gradlew :experiment-runner:test --tests '*StateMachineTest' --tests '*ResultStoreTest'
```

Expected: invalid transitions rejected; parallel append test produces valid CSV/JSONL without lost lines.

Фактический результат Task 5: все семь шагов выполнены в master по прямому разрешению пользователя 28.10.2026, без создания веток и коммитов. Реализованы строгий YAML loader/defaults, автомат состояний, атомарное файловое хранилище, summary и restart recovery. Минимальный LabController.cleanup и CleanupResult перенесены из Task 6; физический адаптер не имитирует успех, при его отсутствии startup незавершённых опытов отклоняется после записи FAILED. В summary явно разделены оконные агрегаты, конец измерений и cleanup; recoveryTime требует явного завершения Executor. Общий прогон: 124 теста, 69 новых Runner, 0 ошибок/пропусков, BUILD SUCCESSFUL. JAR отдельно стартовал с exitCode 0. Отчёт — docs/implementation/task-05-runner-state-and-result-store.md; XML и демонстрационный набор пяти файлов — docs/experiments/task5-evidence/.

---

### Task 6: Оркестрация эксперимента и REST API Runner

**Files:**
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/client/LoadGeneratorClient.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/client/CruiseControlClient.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/client/PrometheusClient.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/client/RecoveryControlStatus.java`
- Modify: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lab/LabController.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lab/LabValidation.java`
- Modify: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lab/CleanupResult.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lifecycle/ExperimentCoordinator.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/web/ExperimentApiController.java`
- Modify: `experiment-platform/experiment-runner/src/main/resources/application.yml`
- Test: `experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/lifecycle/ExperimentCoordinatorTest.java`
- Test: `experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/web/ExperimentApiControllerTest.java`

**Interfaces:**
- Consumes: Load Generator API, Cruise Control API, Prometheus API, `LabController`, result store.
- Produces: все `/api/experiments`, `/api/profiles` и `/api/lab/reset` endpoints из спецификации.

- [x] **Step 1: Зафиксировать порты внешних систем**

```java
public interface LabController {
  LabValidation validate(ExperimentSpec spec);
  void prepare(ExperimentSpec spec);
  void injectFault(FaultSpec fault);
  CleanupResult cleanup();
}

public interface CruiseControlClient {
  String startRecovery(ExperimentSpec spec);
  RecoveryControlStatus status();
  void stopRecovery();
}
```

`startRecovery` отображает `RecoverySpec` в параметры одного execution: `replication_throttle` получает initial rate, `recovery_control` — флаг adaptive throttle, а `replica_movement_strategies` включает `RiskAwareReplicaMovementStrategy` только при `riskOrderingEnabled=true`. Это позволяет сравнивать шесть вариантов без перезапуска Cruise Control.

- [x] **Step 2: Написать тест счастливого пути coordinator**

Проверить строгий порядок:

```text
validate → prepare → load.start → warm-up → fault → recovery.start
→ poll metrics/status → load.stop → cleanup → summary
```

Fake clock завершает recovery после трёх poll. Assert проверяет состояния от `CREATED` до `COMPLETED`.

- [x] **Step 3: Написать тест ошибки и ручной остановки**

При исключении из `startRecovery` должны быть вызваны `load.stop` и `cleanup`, а конечное состояние — `FAILED`. При `stop(id)` новые fault/recovery operations не запускаются, cleanup вызывается один раз, результат — `CANCELLED`.

- [x] **Step 4: Реализовать coordinator в одном worker thread**

Использовать `ReentrantLock.tryLock()` для единственного активного опыта. Poll interval — 1 секунда для UI, при этом Cruise Control самостоятельно принимает решение раз в 10 секунд. Timeout берётся из `ExperimentSpec`.

- [x] **Step 5: Реализовать HTTP clients с конечными timeout**

Connect timeout 3 секунды, timeout полного HTTP-ответа 10 секунд. GET — максимум три попытки с паузами 1/2 секунды между ними. POST start и stop не повторяются автоматически; применение throttle относится к будущему контроллеру. Запущенное восстановление отслеживается по User-Task-ID Cruise Control; неоднозначный старт блокирует новый запуск до подтверждения очистки.

- [x] **Step 6: Реализовать API conflict и problem details**

`POST /api/experiments` возвращает `202` и `{id,state}`. При активном опыте — `409` с RFC 9457 ProblemDetail. Неизвестный ID — `404`. Невалидный YAML — `400` с полем и причиной.

- [x] **Step 7: Запустить MVC и coordinator tests**

```bash
./gradlew :experiment-runner:test --tests '*ExperimentCoordinatorTest' --tests '*ExperimentApiControllerTest'
```

- [x] **Step 8: Контрольная точка**

Запустить Runner с fake adapters Spring profile `test-lab`, создать опыт через curl, дождаться `COMPLETED` и проверить пять файлов результата.

Результат Task 6 (2026-10-29): реализованы coordinator, HTTP clients, REST API и test-lab. Общий прогон — 172 теста без ошибок; финальный JAR прошёл curl smoke (COMPLETED, ранняя CANCELLED, 400/404/409, reset, пять файлов). Реальный DockerLabController остаётся Task 9, расширение Cruise Control — Tasks 12–13. Отчёт: docs/implementation/task-06-experiment-orchestration-api.md. Ветки и коммиты не создавались.

---

### Task 7: UI и сценарные скрипты

**Files:**
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/web/PageController.java`
- Create: `experiment-platform/experiment-runner/src/main/resources/templates/index.html`
- Create: `experiment-platform/experiment-runner/src/main/resources/templates/active.html`
- Create: `experiment-platform/experiment-runner/src/main/resources/templates/results.html`
- Create: `experiment-platform/experiment-runner/src/main/resources/static/js/active-experiment.js`
- Create: `experiment-platform/experiment-runner/src/main/resources/static/css/app.css`
- Create: `infrastructure/scripts/run-experiment.sh`
- Create: `infrastructure/scripts/stop-experiment.sh`
- Create: `infrastructure/scripts/reset-lab.sh`
- Test: `experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/web/PageControllerTest.java`
- Test: `infrastructure/tests/api-scripts-smoke.sh`

**Interfaces:**
- Consumes: Runner REST API.
- Produces: страницы `/`, `/experiments/{id}`, `/experiments/{id}/results` и CLI wrappers того же API.

- [x] **Step 1: Написать MVC-тест страниц**

```java
mockMvc.perform(get("/"))
    .andExpect(status().isOk())
    .andExpect(content().string(containsString("Запустить эксперимент")));
mockMvc.perform(get("/experiments/run-1"))
    .andExpect(content().string(containsString("Остановить")));
```

- [x] **Step 2: Реализовать страницу запуска**

Форма выбирает один YAML из `/api/profiles`, позволяет изменить `produceP99Ms`, `maxErrorRate` и seed и показывает результат серверной валидации. Submit вызывает `POST /api/experiments`, затем открывает active page.

- [x] **Step 3: Реализовать live page**

Раз в секунду запрашивать status, metrics и events. Chart.js показывает четыре графика: p99 и SLO; throttle; remaining bytes; error rate. Отдельно показать state, constraint state, последнее решение и warning. Кнопка Stop вызывает API один раз и отключается.

- [x] **Step 4: Реализовать results page**

Показать summary cards для time-to-safe, recovery time, critical partition-seconds, SLO violation time и p99. Таблица событий отображает timestamp, source, severity и message.

- [x] **Step 5: Реализовать скрипты без дублирования логики**

```bash
#!/usr/bin/env bash
set -euo pipefail
scenario_path="$1"
curl --fail-with-body -X POST \
  -H 'Content-Type: application/x-yaml' \
  --data-binary "@${scenario_path}" \
  http://localhost:8080/api/experiments
```

Stop принимает experiment ID. Reset не принимает shell-команды и вызывает только `POST /api/lab/reset`.

- [x] **Step 6: Проверить одинаковый сценарий через UI и script**

Запустить существующий `runner-smoke.yaml` в test-lab через UI и script с разными seed, затем сравнить нормализованные `experiment.json`: различаться должны только ID, timestamps и seed. Указанный ранее `smoke-fixed.yaml` в текущем проекте отсутствует; реальная интеграция стенда остаётся Task 9.

- [x] **Step 7: Контрольная точка**

```bash
./gradlew :experiment-runner:test --tests '*PageControllerTest'
bash infrastructure/tests/api-scripts-smoke.sh
```

Результат Task 7 (2026-10-31): реализованы три страницы, четыре графика, чтение готового summary и CLI wrappers. Общий прогон — 178 Java-тестов без ошибок, 6 JS-тестов. Реальный браузер подтвердил запуск/графики/результат/валидацию/остановку/reset. CLI smoke подтвердил равенство полных experiment.json UI и CLI после исключения ID, времён и seed; пять файлов и API summary проверены. Все опыты имитационные (test-lab), Kafka/Docker не изменялись. Отчёт: docs/implementation/task-07-experiment-ui-and-scripts.md. Ветки и коммиты не создавались.

---

### Task 8: Служебный мониторинг

**Files:**
- Create: `infrastructure/monitoring/prometheus.yml`
- Create: `infrastructure/monitoring/jmx-kafka.yml`
- Create: `infrastructure/monitoring/jmx-cruise-control.yml`
- Modify: `infrastructure/docker-compose.yml`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/metrics/MonitoringSnapshot.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/metrics/MonitoringCollector.java`
- Test: `experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/metrics/MonitoringCollectorTest.java`
- Test: `infrastructure/tests/monitoring-smoke.sh`

**Interfaces:**
- Consumes: Prometheus HTTP API and read-only Docker stats.
- Produces: `MonitoringSnapshot` with broker CPU, memory, network, disk, replica action count and Cruise Control execution state.

- [x] **Step 1: Написать Prometheus client test через WireMock**

Ответ с matrix result должен преобразовываться в `Map<BrokerId, Double>`. Empty result возвращает snapshot с `available=false`, но не завершает эксперимент.

- [x] **Step 2: Добавить JMX exporters и Prometheus в Compose**

Kafka exporter отдаёт broker bytes in/out, request latency, under-replicated partitions и replica fetcher lag. Cruise Control exporter отдаёт executor replica actions и movement rate. Prometheus scrape interval — 5 секунд, retention — 24 часа.

- [x] **Step 3: Реализовать collector**

```java
public record MonitoringSnapshot(
    Instant timestamp,
    boolean available,
    Map<Integer, Double> brokerCpuPercent,
    Map<Integer, Double> brokerMemoryBytes,
    Map<Integer, Double> brokerNetworkOutBytesPerSecond,
    Map<Integer, Double> brokerDiskWriteBytesPerSecond,
    Double underReplicatedPartitions,
    Double executorReplicaActions,
    String executionState,
    List<String> errors) {
}
```

Collector добавляет snapshot в `metrics.csv`, но не передаёт его как замену `LoadMetricsSnapshot`.

- [x] **Step 4: Написать smoke-check**

```bash
curl --fail --silent 'http://localhost:9091/api/v1/query?query=up' \
  | jq -e '.status == "success" and (.data.result | length) >= 5'
```

- [x] **Step 5: Контрольная точка**

Остановить Prometheus во время fake-эксперимента: Runner должен записать warning `MONITORING_UNAVAILABLE`, продолжить SLO-контур и отметить summary как имеющий неполные диагностические данные.

Результат Task 8 (2026-10-31): JMX Exporter/Prometheus подключены, реальный dev smoke подтвердил 4 брокера + CC, 5s scrape и 24h retention. MonitoringCollector сохраняет per-broker diagnostics в 14-й колонке CSV, старые 13 колонок читаются. Общий прогон: 192 теста без ошибок. Реальная остановка Prometheus во время fake-опыта дала MONITORING_UNAVAILABLE, сохранение SLO/восстановительных сигналов, COMPLETED и diagnosticDataComplete=false; Prometheus восстановлен и повторный smoke успешен. Реальное восстановление Kafka/эффективность метода здесь не проверяются. Отчёт: docs/implementation/task-08-lab-monitoring.md. Ветки и коммиты не создавались.

---

### Task 9: Ресурсные профили, отказы и калибровка

**Files:**
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lab/CommandRunner.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lab/DockerLabController.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lab/ResourceProfileApplier.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lab/ResourceProfileScheduler.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lab/FaultActionExecutor.java`
- Create: `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lab/LabCleanupService.java`
- Create: `infrastructure/profiles/normal.yaml`
- Create: `infrastructure/profiles/network-constrained.yaml`
- Create: `infrastructure/profiles/disk-constrained.yaml`
- Create: `infrastructure/profiles/high-latency.yaml`
- Create: `infrastructure/profiles/burst-load.yaml`
- Create: `infrastructure/profiles/broker-failure.yaml`
- Create: `infrastructure/profiles/zone-degradation.yaml`
- Create: `infrastructure/profiles/combined-degradation.yaml`
- Create: `infrastructure/scripts/apply-profile.sh`
- Create: `infrastructure/scripts/inject-fault.sh`
- Create: `infrastructure/scripts/cleanup-lab.sh`
- Create: `infrastructure/scripts/calibrate-network.sh`
- Create: `infrastructure/scripts/calibrate-disk.sh`
- Create: `infrastructure/scripts/calibrate-host.sh`
- Create: `infrastructure/scripts/calibrate-kafka.sh`
- Create: `docs/experiments/calibration-protocol.md`
- Test: `experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/lab/LabCleanupServiceTest.java`
- Test: `experiment-platform/experiment-runner/src/test/java/ru/nsu/replicarecovery/runner/lab/ResourceProfileSchedulerTest.java`
- Test: `infrastructure/tests/resource-profile-smoke.sh`

**Interfaces:**
- Consumes: `ResourceSpec`, `FaultSpec`, whitelisted operation enum.
- Produces: verified `LabValidation`, fault events and idempotent `CleanupResult`.

- [x] **Step 1: Написать тест whitelist**

```java
assertThatThrownBy(() -> commandRunner.run("rm", "-rf", "/"))
    .isInstanceOf(IllegalArgumentException.class)
    .hasMessageContaining("Operation is not allowed");
```

Разрешить только фиксированные script paths и аргументы broker/profile, прошедшие regex `[a-z0-9-]+`.

- [x] **Step 2: Реализовать network profile**

Скрипт применяет `tc qdisc replace` с HTB/netem внутри network namespace контейнера. После применения `tc -s qdisc show` сохраняется в event log. Cleanup использует `tc qdisc del dev eth0 root` и считает отсутствие qdisc успешным повторным вызовом.

- [x] **Step 3: Реализовать CPU и disk limits**

CPU меняется через `docker update --cpus`. Disk script определяет major:minor устройства, на котором лежит Kafka volume, и пишет `io.max` cgroup v2. Если `io.max` недоступен или fio не подтверждает предел, `validate` возвращает unsupported и Runner останавливается до warm-up.

- [x] **Step 4: Реализовать fault actions**

Поддержать enum:

```java
STOP_BROKER, KILL_BROKER, RESTART_BROKER,
ISOLATE_BROKER, ISOLATE_DOMAIN,
LIMIT_NETWORK, ADD_LATENCY, ADD_PACKET_LOSS, LIMIT_DISK
```

`FaultActionExecutor` записывает событие до и после операции. Запланированный недоступный broker считается успешным fault только после healthcheck, подтверждающего недоступность.

`ResourceProfileScheduler` принимает заранее валидированный список `(offset, profile)` из YAML, использует монотонные часы Runner и применяет каждое изменение ровно один раз. Тест с fake clock проверяет переход `normal → network-constrained → normal` на заданных смещениях; интерактивные незаписанные в сценарии изменения API не добавляются.

- [x] **Step 5: Реализовать идемпотентную очистку**

Порядок: остановить generator → остановить recovery → удалить tc → сбросить CPU/io.max → запустить остановленные брокеры → дождаться health → проверить отсутствие лишних reassignments. Каждая операция выполняется даже если предыдущая завершилась ошибкой; aggregate result хранит все причины.

- [x] **Step 6: Выполнить сетевую калибровку**

```bash
bash infrastructure/scripts/calibrate-network.sh normal
bash infrastructure/scripts/calibrate-network.sh network-constrained
```

Скрипт запускает iperf3 минимум на 60 секунд и сохраняет target, mean, p95 и deviation. Профиль проходит при bandwidth ±10% и latency ±20%.

- [x] **Step 7: Выполнить дисковую калибровку**

```bash
bash infrastructure/scripts/calibrate-disk.sh normal
bash infrastructure/scripts/calibrate-disk.sh disk-constrained
```

Использовать fio sequential и random read/write по 4 KiB и 1 MiB блокам, runtime 60 секунд, direct I/O. Не использовать Kafka data files как fio target. Дисковый профиль проходит при измеренной полосе ±10% от target; неподтверждённый профиль не допускается к итоговой серии.

- [x] **Step 8: Зафиксировать параметры хоста и сравнить размещение генератора в WSL2/Docker**

Выполнить `calibrate-host.sh` и `calibrate-kafka.sh`. Первый сохраняет модель CPU, RAM, накопитель, версии Windows/WSL2/Docker/Java/Kafka/Cruise Control и фоновую загрузку. Второй сравнивает baseline produce p99/throughput без recovery в контейнере и при прямом WSL2-запуске генератора; разница фиксируется как эффект размещения клиента. Один последовательный прогон не отделяет виртуализацию от сетевого маршрута, окружения и фоновой нагрузки. Результаты, допуски и причины исключения неподтверждённых профилей записать в `calibration-protocol.md`.

- [x] **Step 9: Контрольная точка**

Дважды применить и дважды очистить каждый профиль. Второй cleanup должен вернуть success. После него network/disk benchmark должен вернуться к normal profile.

Фактическое выполнение: 211 Java-тестов и 24 Python-теста PASS; 9 профилей дважды применены либо получили ожидаемый unsupported и дважды очищены; 6 fault actions проверены физически. Network-constrained откалиброван (100 Мбит/с → около 95,6 в обоих направлениях), normal network/fio повторены после очистки. Конечный disk limit недоступен из-за read-only io.max; неподтверждённые jitter/loss исключены. Результаты и ограничения: `docs/implementation/task-09-lab-profiles-and-faults.md`, `docs/experiments/calibration-protocol.md`.

---

### Task 10: Контракты и конфигурация контроллера в Cruise Control

**Files:**
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/ControlAction.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/ConstraintState.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/ControlInput.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/ControlDecision.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/SloMetrics.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryControlSettings.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/ThrottleControlPolicy.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryControlState.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/config/constants/ExecutorConfig.java`
- Modify: `cruise-control/config/cruisecontrol.properties`
- Test: `cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryControlConfigTest.java`

**Interfaces:**
- Consumes: Cruise Control `KafkaCruiseControlConfig`.
- Produces: стабильные типы метода и config keys для Tasks 11–13.

- [x] **Step 1: Написать config test**

Проверить defaults: disabled, interval 10000, metrics window 60000, stale grace 30000, additive step 5 MiB/s, maximum change 20 MiB/s, decrease factor 0.7, healthy ratio 0.85, two healthy windows, cooldown 20000 and minimum observations 100. Safe fallback по умолчанию равен initial throttle и после калибровки задаётся профилем.

- [x] **Step 2: Добавить config keys в `ExecutorConfig`**

```text
recovery.control.enabled
recovery.control.policy.class
recovery.control.slo.metrics.provider.class
recovery.control.slo.url
recovery.control.interval.ms
recovery.control.metrics.window.ms
recovery.control.metrics.stale.grace.ms
recovery.control.initial.throttle.bytes.per.second
recovery.control.min.throttle.bytes.per.second
recovery.control.max.throttle.bytes.per.second
recovery.control.additive.step.bytes.per.second
recovery.control.max.change.bytes.per.second
recovery.control.multiplicative.decrease
recovery.control.healthy.slo.ratio
recovery.control.healthy.windows
recovery.control.cooldown.ms
recovery.control.minimum.observations
recovery.control.safe.fallback.throttle.bytes.per.second
recovery.control.progress.floor.bytes.per.second
recovery.control.min.progress.bytes.per.second
recovery.control.no.progress.windows
```

Kafka `ConfigDef` проверяет положительные числа, factor `(0,1)`, healthy ratio `(0,1]` и min ≤ initial ≤ max.

- [x] **Step 3: Создать точные records**

```java
public enum ControlAction { INCREASE, HOLD, DECREASE, PROGRESS_GUARD }

public enum ConstraintState {
  SATISFIED, SLO_AT_RISK, CONSTRAINTS_UNSATISFIABLE, METRICS_STALE
}

public record RecoveryControlSettings(
    double produceP99Ms,
    double maxErrorRate,
    long initialThrottleBytesPerSecond,
    long minThrottleBytesPerSecond,
    long maxThrottleBytesPerSecond,
    long safeFallbackThrottleBytesPerSecond,
    long additiveStepBytesPerSecond,
    long maxChangeBytesPerSecond,
    double multiplicativeDecrease,
    double healthySloRatio,
    int healthyWindows,
    long minimumObservations,
    long cooldownMs,
    long controlIntervalMs,
    long metricsWindowMs,
    long staleGraceMs,
    long progressFloorBytesPerSecond,
    long minProgressBytesPerSecond,
    int noProgressWindows) {
}

public record SloMetrics(
    long windowStartMs,
    long windowEndMs,
    long generatedAtMs,
    long requestCount,
    Double p50Ms,
    Double p95Ms,
    Double p99Ms,
    long errorCount,
    double errorRate,
    double offeredRps,
    double achievedRps,
    long bytesSent,
    long outstandingRequests,
    RecoveryControlSettings settings,
    boolean fresh) {
}

public record ControlInput(
    long timestampMs,
    long windowMs,
    RecoveryControlSettings settings,
    SloMetrics slo,
    boolean metricsFresh,
    long currentThrottleBytesPerSecond,
    long remainingBytes,
    long progressBytesPerSecond,
    Double networkUtilizationRatio,
    Double diskUtilizationRatio,
    int consecutiveHealthyWindows,
    int consecutiveNoProgressWindows,
    ControlAction previousAction,
    ConstraintState previousConstraintState,
    long previousDecisionTimestampMs) {
}

public record ControlDecision(
    ControlAction action,
    long throttleBytesPerSecond,
    ConstraintState constraintState,
    String reason,
    List<String> warnings,
    long timestampMs,
    ControlInput evaluatedInput) {
}

public record RecoveryControlState(
    boolean enabled,
    String executionId,
    long currentThrottleBytesPerSecond,
    long remainingBytes,
    long progressBytesPerSecond,
    ControlDecision lastDecision,
    List<String> warnings) {
}
```

`RecoveryControlSettings` содержит SLO, min/initial/max/safe-fallback throttle, additive step, maximum change per cycle, multiplicative decrease, healthy ratio/windows, minimum observations, cooldown, control interval, metrics window, stale grace, progress floor, minimum progress и число no-progress windows. `HttpSloMetricsProvider` получает эти значения из `controlSettings` активного запуска. Значения `ExecutorConfig` используются как проверенные defaults до первого ответа и при отсутствии полей; некорректная внешняя конфигурация отклоняется целиком.

`evaluatedInput` фиксирует использованные значения вместе с решением для `decisions.jsonl`. Предыдущее решение представлено в следующем входе тремя скалярными полями, поэтому JSON не образует рекурсивную цепочку решений.

- [x] **Step 4: Определить policy contract**

```java
public interface ThrottleControlPolicy extends Configurable {
  ControlDecision decide(ControlInput input);
}
```

Policy не получает AdminClient, HTTP client или Executor; она остаётся чистой и детерминированной.

- [x] **Step 5: Контрольная точка**

```bash
cd /mnt/c/diplom/cruise-control
./gradlew :cruise-control:test --tests '*RecoveryControlConfigTest'
```

Проверка завершена на JDK 17. Прошли 6 новых и 26 существующих тестов конфигурации, Checkstyle и SpotBugs. [Отчёт о реализации](../../implementation/task-10-recovery-control-config.md).

---

### Task 11: HTTP SLO provider, измерение прогресса и AIMD

**Files:**
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/SloMetricsProvider.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/HttpSloMetricsProvider.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryProgressSnapshot.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryProgressSampler.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/AimdThrottleControlPolicy.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryController.java`
- Test: `cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/HttpSloMetricsProviderTest.java`
- Test: `cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/AimdThrottleControlPolicyTest.java`
- Test: `cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/recovery/RecoveryControllerTest.java`

**Interfaces:**
- Consumes: Load Generator `GET /api/load/metrics/current`, AdminClient log-dir information, types from Task 10.
- Produces: `SloMetricsProvider.current()`, `RecoveryProgressSampler.sample(tasks)`, `RecoveryController.onProgressCheck(...)`.

- [x] **Step 1: Написать WireMock tests для fresh и stale metrics**

Fresh response с `generatedAt` моложе 30 секунд возвращает `fresh=true`. HTTP timeout использует последнее успешное значение до 30 секунд; после этого возвращает `fresh=false` и не подставляет нулевые p99/error rate.

- [x] **Step 2: Реализовать `HttpSloMetricsProvider`**

Использовать `java.net.http.HttpClient`, connect timeout 3 секунды, request timeout 5 секунд. Timestamp проверять по переданному Cruise Control `Time`, чтобы тесты не зависели от wall clock.

Внутренний контракт `SloMetrics`, созданный в Task 10, не зависит от common-model и отражает HTTP JSON явно. Реализовать provider contract:

```java
public interface SloMetricsProvider extends Configurable {
  SloMetrics current();
}
```

Для пустого окна `p99Ms=null`, `requestCount=0`, `fresh=false`; политика не рассматривает это как здоровое окно. JSON-поля `windowStart`, `windowEnd` и `generatedAt` преобразуются в epoch milliseconds на границе provider.

- [x] **Step 3: Написать полную таблицу AIMD-тестов**

```text
healthy x2            -> INCREASE by 5 MiB/s
first healthy window  -> HOLD
p99 violation         -> DECREASE by factor 0.7
error violation       -> DECREASE by factor 0.7
hysteresis band       -> HOLD
cooldown active       -> HOLD
increase over max     -> max
decrease below min    -> min
stale > grace         -> configured safe fallback
too few observations  -> HOLD and METRICS_STALE warning
first full window after fresh recovery -> HOLD
no progress N windows -> PROGRESS_GUARD to progressFloor
SLO bad at floor      -> CONSTRAINTS_UNSATISFIABLE and floor retained
```

- [x] **Step 4: Реализовать AIMD как чистую функцию**

Округлять результат до целого byte/s через `Math.round`, ограничивать абсолютными min/max и `maxChangeBytesPerSecond` относительно текущего значения. `reason` должен содержать stable reason code: `SLO_HEALTHY`, `SLO_P99_EXCEEDED`, `SLO_ERRORS_EXCEEDED`, `HYSTERESIS`, `COOLDOWN`, `INSUFFICIENT_OBSERVATIONS`, `METRICS_STALE`, `METRICS_RECOVERED_WAIT`, `NO_PROGRESS`, `UNSATISFIABLE`.

- [x] **Step 5: Реализовать progress sampler**

Для активных inter-broker tasks запросить `describeLogDirs` исходного и целевого broker. Для каждой реплики оценить remaining bytes как `max(sourceSize - targetSize, 0)`. Если размер недоступен, использовать remaining data из `ExecutionTaskManager` как дискретный fallback и пометить snapshot `estimated=true`.

```java
public record RecoveryProgressSnapshot(
    long timestampMs,
    long remainingBytes,
    long progressBytesPerSecond,
    boolean estimated) {
}
```

- [x] **Step 6: Реализовать controller state**

`onProgressCheck` вызывается чаще или равно 10 секундам, но принимает решение только если прошло `recovery.control.interval.ms`. Он обновляет consecutive counters, вызывает policy, сохраняет immutable `RecoveryControlState` в `AtomicReference` и возвращает decision только при необходимости применить rate.

- [x] **Step 7: Проверить ошибку policy**

Test policy бросает exception. Controller возвращает safe fixed throttle, constraint state `SLO_AT_RISK`, warning `POLICY_FAILURE`, не завершает JVM и сохраняет exception class в reason без stack trace в HTTP status.

- [x] **Step 8: Контрольная точка**

```bash
./gradlew :cruise-control:test --tests '*HttpSloMetricsProviderTest' --tests '*AimdThrottleControlPolicyTest' --tests '*RecoveryControllerTest'
```

Проверка завершена на JDK 17. Прошли 24 теста пакета executor.recovery, Checkstyle и SpotBugs. [Отчёт о реализации](../../implementation/task-11-aimd-recovery-controller.md).

---

### Task 12: Динамическое применение throttle и read-only status

**Files:**
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/ReplicationThrottleHelper.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/Executor.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/KafkaCruiseControl.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/CruiseControlEndPoint.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/KafkaCruiseControlServletUtils.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/parameters/ParameterUtils.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/parameters/RebalanceParameters.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/parameters/RecoveryControlParameters.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/handler/sync/RecoveryControlRequest.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/servlet/response/RecoveryControlStatus.java`
- Test: `cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/ReplicationThrottleHelperTest.java`
- Test: `cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/ExecutorRecoveryControllerTest.java`
- Test: `cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/servlet/RecoveryControlEndpointTest.java`

**Interfaces:**
- Consumes: `RecoveryController`, active and pending `ExecutionTask`, existing `ReplicationThrottleHelper` lifecycle.
- Produces: изменение broker leader/follower rate во время execution и `GET /kafkacruisecontrol/recovery_control?json=true`.

- [x] **Step 1: Написать падающий тест регистрации endpoint**

Добавить `RECOVERY_CONTROL` как GET endpoint и проверить, что `KafkaCruiseControlServletUtils.requestParameterFor(RECOVERY_CONTROL)` возвращает wrapper для `RecoveryControlRequest` и `RecoveryControlParameters`. До изменения enum и mapping тест должен не компилироваться.

```java
assertThat(requestParameterFor(RECOVERY_CONTROL).requestClass())
    .isEqualTo(RecoveryControlRequest.class);
assertThat(requestParameterFor(RECOVERY_CONTROL).parametersClass())
    .isEqualTo(RecoveryControlParameters.class);
```

- [x] **Step 2: Написать тест смены rate**

С mock AdminClient: начальный `10 MiB/s`, затем `20 MiB/s`. Проверить два `incrementalAlterConfigs` для leader/follower rate, сохранение множества уже throttled brokers и отсутствие очистки списка throttled replicas между обновлениями.

- [x] **Step 3: Добавить атомарный rate update в helper**

```java
public synchronized void updateThrottleRate(
    long throttleBytesPerSecond) {
  this._throttleRate = throttleBytesPerSecond;
  setBrokerThrottleRate(_throttledBrokers);
}
```

`setThrottles` добавляет участвующие живые broker в `_throttledBrokers`; будущие batches получают последнее значение `_throttleRate`. Списки throttled replicas сохраняются для active/pending proposals; очистка по-прежнему выполняется штатным `clearThrottles` после завершения задач.

- [x] **Step 4: Встроить controller в существующий progress loop**

Изменить сигнатуру на `waitForInterBrokerReplicaTasksToFinish(result, throttleHelper)`. Внутри метода, сразу после получения cluster state, вызвать progress sampler и controller. Если decision меняет rate, вызвать `throttleHelper.updateThrottleRate(decision.throttleBytesPerSecond())`. Один `ReplicationThrottleHelper` живёт весь `interBrokerMoveReplicas` execution.

Добавить boolean query parameter `recovery_control` в `RebalanceParameters` и передать его до `Executor`. Контроллер создаётся только если master switch `recovery.control.enabled=true` и параметр текущего execution `recovery_control=true`; иначе код проходит прежний путь без HTTP-запросов и с исходным `_replicationThrottle`. Параметр по умолчанию `false`, поэтому старые запросы сохраняют прежнее поведение.

- [x] **Step 5: Гарантировать cleanup**

В `finally` execution вызвать controller stop и штатную очистку throttle. Тест exception path проверяет, что dynamic rate не остаётся в broker configs после остановки.

- [x] **Step 6: Добавить read-only endpoint**

JSON:

```json
{
  "enabled": true,
  "executionId": "run-001",
  "currentThrottleBytesPerSecond": 20971520,
  "remainingBytes": 104857600,
  "progressBytesPerSecond": 5242880,
  "lastAction": "INCREASE",
  "constraintState": "SATISFIED",
  "reason": "SLO_HEALTHY",
  "warnings": [],
  "decisionTimestampMs": 1789020000000
}
```

Endpoint не изменяет execution и возвращает `enabled=false` с null executionId, если метод выключен.

- [x] **Step 7: Запустить regression и новые tests**

```bash
./gradlew :cruise-control:test --tests '*ReplicationThrottleHelperTest' --tests '*ExecutorRecoveryControllerTest' --tests '*RecoveryControlEndpointTest'
./gradlew :cruise-control:test
```

Новые тесты и все тесты `ReplicationThrottleHelper` прошли. Из 1153 тестов полного прогона 1151 прошёл, один штатно пропущен и один завершился тайм-аутом. Сценарий с тайм-аутом прошёл при отдельных повторах на Task 11 и Task 12.

- [x] **Step 8: Контрольная точка на стенде**

Запустить STEP load и recovery. Poll broker configs и status endpoint раз в 10 секунд. Должны наблюдаться минимум одно INCREASE и одно DECREASE без перезапуска Cruise Control и без остановки User-Task-ID.

На Kafka 4.0.0 подтверждены повышение 1 → 2 МиБ/с и снижение 3 → 2,1 МиБ/с в одном исполнении. После остановки проверено снятие временных ограничений. [Отчёт Task 12](../../implementation/task-12-dynamic-recovery-throttle.md).

---

### Task 13: Риск-ориентированный порядок задач

**Files:**
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/strategy/RecoveryRiskLevel.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/strategy/RecoveryTaskContext.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/strategy/RecoveryRiskPolicy.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/strategy/RecoveryTaskOrderingStrategy.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/strategy/DomainAwareRecoveryRiskPolicy.java`
- Create: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/strategy/RiskAwareReplicaMovementStrategy.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/config/constants/ExecutorConfig.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/ExecutionTask.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/ExecutionTaskPlanner.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/ExecutionTaskManager.java`
- Modify: `cruise-control/cruise-control/src/main/java/com/linkedin/kafka/cruisecontrol/executor/Executor.java`
- Test: `cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/strategy/DomainAwareRecoveryRiskPolicyTest.java`
- Test: `cruise-control/cruise-control/src/test/java/com/linkedin/kafka/cruisecontrol/executor/strategy/RiskAwareReplicaMovementStrategyTest.java`

**Interfaces:**
- Consumes: существующий `ReplicaMovementStrategy`, `ExecutionProposal`, rack metadata, replica sizes and `ExecutionTask.createdTimeMs()`.
- Produces: chainable `RiskAwareReplicaMovementStrategy` that changes only pending-task order.

- [x] **Step 1: Написать risk level tests**

```text
one available replica                -> CRITICAL
all available replicas in one rack   -> CRITICAL
copies below safety target            -> DEGRADED
racks below safety target             -> DEGRADED
planned movement with safe placement  -> NORMAL
```

- [x] **Step 2: Добавить измеряемое время ожидания в `ExecutionTask`**

Добавить `createdTimeMs` в конструктор и accessor. `ExecutionTaskManager`, который уже получает `Time`, передаёт его в `ExecutionTaskPlanner`; planner ставит `time.milliseconds()` при создании каждой задачи. Старые constructor overloads сохраняются для совместимости тестов и делегируют с `createdTimeMs=0`; strategy трактует нулевое значение как `nowMs`, чтобы старые задачи не получили искусственный максимальный aging.

```java
public long createdTimeMs() {
  return _createdTimeMs;
}
```

- [x] **Step 3: Реализовать `RecoveryTaskContext`**

```java
public record RecoveryTaskContext(
    String topic,
    int partition,
    int requiredCopies,
    int availableCopies,
    int requiredDomains,
    Set<String> availableDomains,
    long replicaSizeBytes,
    double estimatedCopySeconds,
    int sourceBroker,
    int destinationBroker,
    String destinationDomain,
    Double sourceLoadRatio,
    Double destinationLoadRatio,
    long createdTimeMs,
    long nowMs) {
}
```

```java
public interface RecoveryTaskOrderingStrategy {
  List<ExecutionTask> order(
      Collection<ExecutionTask> pendingTasks,
      StrategyOptions options,
      long nowMs);
}
```

`RiskAwareReplicaMovementStrategy` адаптирует этот независимый ordering contract к upstream `ReplicaMovementStrategy`; `DomainAwareRecoveryRiskPolicy` не знает о mutable очередях Executor.

- [x] **Step 4: Реализовать оценку снижения риска**

`DomainAwareRecoveryRiskPolicy` возвращает level и numeric benefit. Benefit: `100` за переход с одной копии к двум, `20` за каждую восстановленную копию до safety target и `30` за каждый новый домен до domain target. Destination domain берётся из rack metadata; текущая загрузка source/destination корректирует `estimatedCopySeconds`, но при отсутствии метрик остаётся `null` и не меняет базовую оценку. Эти веса конфигурируются, но defaults фиксируются тестами.

- [x] **Step 5: Написать comparator tests**

Проверить порядок: CRITICAL раньше DEGRADED; внутри уровня больше `benefit / max(copySeconds,1)` раньше; каждые 60 секунд ожидания добавляют aging bonus 0.1; равенство разрешается topic, partition, destination broker. Отдельный тест передаёт IN_PROGRESS task и проверяет, что strategy его не пересортировывает и не отменяет.

- [x] **Step 6: Реализовать chainable strategy**

Реализовать текущий upstream `ReplicaMovementStrategy` и использовать `StrategyOptions` для cluster/rack metadata. Каждый вызов `applyStrategy` создаёт comparator с одним captured `nowMs`; время внутри comparator не меняется, пока живёт соответствующий `SortedSet`. После risk comparator применяется штатный base comparator для полного и устойчивого порядка.

- [x] **Step 7: Перестраивать только очередь pending tasks между batch**

`ExecutionTaskPlanner.reorderPendingInterBrokerTasks(StrategyOptions)` повторно вызывает выбранную strategy для `_remainingInterBrokerReplicaMovements`, отфильтрованных по `PENDING`, и заменяет broker priority sets. `ExecutionTaskManager` предоставляет этот метод Executor. Executor вызывает его после очередного refresh metadata и перед `getInterBrokerReplicaMovementTasks()` для следующего batch. Множество `inExecutionTasks()` не передаётся и не изменяется.

- [x] **Step 8: Зарегистрировать strategy и параметры оценки**

Добавить класс в разрешённые movement strategies только для экспериментального config profile. В обычном upstream-compatible profile default не менять. В `ExecutorConfig` добавить calibrated bandwidth, critical/copy/domain weights и aging period; defaults равны значениям из Step 4 и 60 секундам для aging.

- [x] **Step 9: Проверить положительный и отрицательный сценарии**

Положительный: RF=4, domains=3, placement=2-1-1. Отрицательный контроль: RF=3, domains=3, placement=1-1-1. Записать фактический task order из Executor event log.

На стенде из шести брокеров подтверждён относительный порядок `critical-small` → `domain-repair` → `normal-large`. Партиция RF=4 после отказа вернулась с двух доступных доменов к трём. Контроль RF=3 сохранил три доступных домена. [Сверка запуска и размещения](../../../results/task13/live-final/verification.json).

- [x] **Step 10: Контрольная точка**

```bash
./gradlew :cruise-control:test --tests '*DomainAwareRecoveryRiskPolicyTest' --tests '*RiskAwareReplicaMovementStrategyTest'
```

В положительном test critical smaller replica должна стартовать раньше normal large replica; в отрицательном стратегия не должна искусственно показывать доменный выигрыш.

Прошли 48 целевых тестов. [Отчёт Task 13](../../implementation/task-13-risk-aware-recovery-order.md).

---

### Task 14: Сквозная приёмка и сценарии сравнения

**Files:**
- Create: `infrastructure/scenarios/smoke-fixed.yaml`
- Create: `infrastructure/scenarios/smoke-adaptive-step.yaml`
- Create: `infrastructure/scenarios/domain-positive.yaml`
- Create: `infrastructure/scenarios/domain-negative.yaml`
- Create: `infrastructure/scenarios/metrics-stale.yaml`
- Create: `infrastructure/scenarios/unsatisfiable.yaml`
- Create: `infrastructure/tests/end-to-end.sh`
- Create: `docs/experiments/acceptance-protocol.md`

**Interfaces:**
- Consumes: все runtime components Tasks 2–13.
- Produces: повторяемый acceptance run и полный каталог результата для каждого обязательного поведения.

- [x] **Step 1: Описать шесть method variants**

```text
fixed-conservative
fixed-tuned
stock-concurrency-adjuster
adaptive-throttle-only
risk-ordering-only
full-method
```

Каждый variant задаётся только YAML-полями enable/strategy/throttle; отдельные code branches не создаются.

- [x] **Step 2: Реализовать deterministic data preparation**

Скрипт создаёт темы, генерирует заданный объём данных, применяет reassignment JSON для нужного placement и ждёт stable cluster. Он сохраняет исходное распределение и проверяет его перед fault.

- [x] **Step 3: Реализовать end-to-end assertions**

```bash
jq -e '.finalState == "COMPLETED"' results/acceptance/summary.json
jq -e '.filesComplete == true' results/acceptance/summary.json
test "$(wc -l < results/acceptance/decisions.jsonl)" -gt 2
awk -F, 'NR>1 { seen[$8]=1 } END { exit !(length(seen) >= 2) }' results/acceptance/metrics.csv
```

Дополнительные assertions: stale scenario содержит `METRICS_STALE`; unsatisfiable содержит `CONSTRAINTS_UNSATISFIABLE`; stop scenario заканчивается `CANCELLED`; cleanup check проходит после каждого.

- [x] **Step 4: Проверить recovery ordering**

Из event log извлечь `TASK_STARTED` и подтвердить, что первый CRITICAL task соответствует ожидаемому partition. Для negative control ожидать одинаковый risk level и штатный tie-break.

- [x] **Step 5: Проверить повторный запуск**

Выполнить smoke-adaptive-step пять раз с seed 1–5 в рандомизированном порядке. Все каталоги должны иметь одну schemaVersion, полный набор файлов и разные experiment ID.

- [x] **Step 6: Запустить все автоматические проверки**

```bash
cd /mnt/c/diplom/experiment-platform && ./gradlew test
cd /mnt/c/diplom/cruise-control && ./gradlew :cruise-control:test
cd /mnt/c/diplom && bash infrastructure/tests/end-to-end.sh
```

- [x] **Step 7: Контрольная точка**

Заполнить `acceptance-protocol.md` фактическими командами, версиями, durations и ссылками на каталоги результатов. Все 12 критериев готовности из спеки должны иметь отдельный PASS/FAIL и доказательство.

---

### Task 15: Итоговая серия экспериментов и обработка результатов

Подготовлены сценарии, порядок и скрипты анализа. После обновления
Docker Engine до 29.9.3 дисковые профили прошли калибровку на брокере.
Исправлены ранний сбор метрик и очистка ограничений репликации.
Все шесть пилотов завершены с проверенной очисткой и полным покрытием
наблюдаемого риска. Запущена новая полная серия из 180 опытов.
После 12 проверенных опытов серия остановлена перед строкой 13
из-за свободного места на C (<5 ГиБ); стенд очищен. Анализ обновлён
по 12 результатам, для продолжения требуется свободное место.
Место освобождено сжатием VHDX Docker: на C около 61 ГиБ. Подготовлен
запуск строк 13–180 после подключения питания и новой калибровки.
В 20:08 питание подтверждено, продолжение запущено; новый стенд
проходит повторную калибровку.
Подтверждены 18 опытов; строка 19 остановилась на проверке очистки.
Исправлено ожидание применения настроек Kafka после конца измерений,
174 теста Runner прошли, один пропущен. Готовится повтор со строки 19;
неудачная попытка сохранена отдельно в отчёте качества.
В 22:12 повтор и оставшиеся 162 опыта запущены в `final-resume-2`;
новый стенд проходит калибровку, ведётся журнал питания и свободного места.
К 22 ноября подтверждён 31 опыт; строка 32 остановилась до запуска
восстановления на подтверждении отказа. Добавлена диагностика без
изменения критериев проверки (22 теста ресурсов прошли); в 02:36
запущен повтор со строки 32 в `final-resume-3`.
Проверены 36 опытов. Внешняя проверка №37 прервана при остановке
Windows; неподтверждённый результат не засчитан. В 13:45 после запуска
Docker и очистки старого проекта возобновлены строки 37–180
в `final-resume-4` с повторной калибровкой.
Проверены 49 опытов. Строка 50 выявила нехватку общего бюджета пяти
проверок отказа: увеличен до 120 с, проба до 20 с, критерии прежние,
23 теста ресурсов прошли. В 17:05 запущен повтор с позиции 50
в `final-resume-5`; изменение подготовки отражено в протоколе.
Подтверждены 70 успешных опытов. №71 получил TIMEOUT после завершения
перемещений, до завершения финализации, очистка успешна. Статус сохранён,
серия остановлена. Запрошен выбор: учитывать тайм-аут как плановый
неуспешный исход и продолжать с №72 либо исследовать финализацию.
Пользователь выбрал разбор финализации. Найдены экспоненциальные паузы
при чтении настроек (53,49 с на финализацию №71) и ложное подтверждение
при ошибке чтения; подготовлены правка и регрессионные тесты. Основная
серия остановлена. Все 40 тестов прошли; технический прогон новой
сборки завершён с COMPLETED, финализация 5,279 с вместо 53,49 с.
Снятие ограничений и очистка подтверждены; прогон сохранён отдельно.
Новые измерения нельзя объединять с прежними 70 в одну выборку:
правка влияет также на ожидания во время операции восстановления.
23 ноября пользователь временно сократил новую серию до 36 опытов:
по одному первому повтору каждой пары из шести сценариев и шести
конфигураций. Добавлен фильтр повторов с сохранением исходных 180
номеров; все 16 тестов анализа проходят в Windows и WSL. В 00:19
запущена новая серия `results/task15/engine29-configwait-v2`
с проверенными копиями сборок и отдельным корнем анализа.
Стенд поднят, выполняется калибровка. При одном повторе разброс
и доверительные интервалы не оцениваются, остальные повторы отложены.
По просьбе пользователя первая калибровка остановлена до первого опыта,
стенд очищен, диск Docker сжат с 33,73 до 4,49 ГиБ (около 46 ГиБ
свободно на C). В 00:45:33 та же серия из 36 опытов перезапущена
в `engine29-configwait-v2/repetition-1-after-compaction` с новой калибровкой.
Подтверждены 11 опытов. Следующая строка №46 остановилась до измерений
из-за аварийного завершения брокера 4 в Kafka Raft; очистка успешна,
ошибка сохранена отдельно. 23 ноября в 13:25:16 запущены оставшиеся
25 строк на прежних сборках в `engine29-configwait-v2/repetition-1-resume-1`
с новой калибровкой. Старые 11 сохраняются, входные параметры не менялись.
Подтверждены 14 опытов. Строка №70 остановилась на очистке из-за
10-секундного HTTP-лимита ответа STOP нагрузки. Он исправлен на 30 с
только для этого запроса, проверки реального результата сохранены.
176 тестов Runner прошли, один пропущен; сравнение архивов показало
изменения только HTTP-клиента. Основные измерительные политики прежние,
14 результатов сохранены, неудачная попытка остаётся в отчёте качества.
23 ноября в 20:48:39 запущены оставшиеся 22 опыта
в `engine29-configwait-v2/repetition-1-resume-2` с новой калибровкой.
Подтверждены 15 опытов; №72 остановился на внутренней гонке остановки
генератора после конца измерений. При прежнем 10-секундном ожидании
ответов добавлен запас 2 с только вызывающему потоку на финализацию.
Все 47 тестов генератора прошли; сравнение байткода подтвердило
неизменность методов нагрузки и измерений. Исходный failed сохранён.
В 23:36:54 (UTC+7) продолжены оставшиеся 21 опыт с №72
в `repetition-1-resume-3`; новая калибровка выполняется на свежем стенде.
[Текущая сводка](../../experiments/results-summary.md).

**Files:**
- Create: `analysis/requirements.txt`
- Create: `analysis/build_dataset.py`
- Create: `analysis/calculate_metrics.py`
- Create: `analysis/plot_results.py`
- Create: `analysis/tests/test_calculate_metrics.py`
- Create: `infrastructure/scenarios/final/broker-failure-constant.yaml`
- Create: `infrastructure/scenarios/final/broker-failure-step-network.yaml`
- Create: `infrastructure/scenarios/final/broker-failure-burst-disk.yaml`
- Create: `infrastructure/scenarios/final/domain-positive-step.yaml`
- Create: `infrastructure/scenarios/final/domain-negative-step.yaml`
- Create: `infrastructure/scenarios/final/combined-degradation-scheduled.yaml`
- Create: `docs/experiments/final-protocol.md`
- Create: `docs/experiments/results-summary.md`
- Create: `docs/experiments/example-result/experiment.json`
- Create: `docs/experiments/example-result/metrics.csv`
- Create: `docs/experiments/example-result/decisions.jsonl`
- Create: `docs/experiments/example-result/events.log`
- Create: `docs/experiments/example-result/summary.json`

**Interfaces:**
- Consumes: каталоги `results/<experiment-id>`.
- Produces: нормализованный dataset, агрегаты по вариантам, доверительные интервалы, графики и зафиксированную область применимости метода.

- [x] **Step 1: Написать тест расчёта ключевых показателей**

```python
def test_critical_partition_seconds():
    rows = [
        {"duration_s": 10, "critical_partitions": 3},
        {"duration_s": 5, "critical_partitions": 1},
    ]
    assert critical_partition_seconds(rows) == 35

def test_slo_violation_area():
    rows = [
        {"duration_s": 2, "p99_ms": 120, "slo_ms": 100},
        {"duration_s": 3, "p99_ms": 90, "slo_ms": 100},
    ]
    assert slo_violation_area(rows) == 40
```

- [x] **Step 2: Реализовать dataset builder**

Проверять schemaVersion и наличие пяти файлов. Объединять только completed runs; failed/cancelled выводить в отдельный quality report. Поля dataset: scenario, method, seed, repetition, p99, errorRate, violationTime, violationArea, recoveryTime, timeToSafe, criticalPartitionSeconds, meanThrottle, hostLoad.

Из одного smoke run автоматически сформировать `docs/experiments/example-result`: оставить первые 60 секунд временного ряда, удалить абсолютные локальные пути и сохранить исходные schemaVersion/units. Тест dataset builder должен прочитать этот пример; вручную редактировать числа нельзя.

- [ ] **Step 3: Создать финальную матрицу**

Минимальная матрица:

| Scenario | Load | Constraint | Methods | Repeats |
|---|---|---|---:|---:|
| broker-failure-constant | CONSTANT | normal | 6 | 5 |
| broker-failure-step | STEP | network | 6 | 5 |
| broker-failure-burst | BURST | disk | 6 | 5 |
| domain-positive | STEP | zone degradation | 6 | 5 |
| domain-negative | STEP | zone degradation | 6 | 5 |
| combined-degradation | SCHEDULED | network+disk | 6 | 5 |

Итого минимум 180 запусков. Перед полной матрицей выполнить pilot по одному запуску каждой строки и оценить длительность; сокращать число методов нельзя, но разрешено уменьшить объём данных одинаково для всех методов, если серия не помещается во временной бюджет.

- [x] **Step 4: Рандомизировать порядок воспроизводимо**

Создать order с seed `20260910`, сохранить CSV до начала серии. Между опытами запускать cleanup и baseline validation. При провале validation серия останавливается.

- [ ] **Step 5: Рассчитать статистику**

Для каждого scenario/method вычислить median, mean, standard deviation и bootstrap 95% CI для time-to-safe, critical partition-seconds и violation area. Сравнение с fixed-tuned выражать абсолютной и относительной разницей. Не объединять разные scenarios в один общий процент выигрыша.

- [ ] **Step 6: Построить графики**

Обязательные графики:

```text
time series: p99 + SLO + throttle + remaining bytes
boxplot: time-to-safe by method
boxplot: critical partition-seconds by method
scatter: SLO violation area vs time-to-safe
bar with CI: full method relative to fixed-tuned
task timeline: risk level and start order for domain-positive
```

- [ ] **Step 7: Сформулировать результат без подгонки**

`results-summary.md` отвечает на четыре вопроса: соблюдён ли SLO-бюджет; уменьшен ли time-to-safe; уменьшены ли critical partition-seconds; в каких сценариях результат статистически неотличим или хуже baseline. `CONSTRAINTS_UNSATISFIABLE` анализируется отдельно как обнаруженное ограничение системы.

- [ ] **Step 8: Контрольная точка**

```bash
cd /mnt/c/diplom
python3 -m pytest analysis/tests -q
python3 analysis/build_dataset.py results analysis/out/dataset.csv
python3 analysis/calculate_metrics.py analysis/out/dataset.csv analysis/out/summary.csv
python3 analysis/plot_results.py analysis/out/dataset.csv analysis/out/figures
```

Expected: tests pass; every completed run appears exactly once; all figures are regenerated from raw results without manual spreadsheet edits.

## Spec coverage matrix

| Specification sections | Implemented by | Verification evidence |
|---|---|---|
| 1–6: problem, goal, scope and metrics | Global constraints, Tasks 1 and 15 | normalized scenario plus final time-to-safe, critical partition-seconds and SLO budget report |
| 7: architecture | Tasks 2–9 and 12 | Compose smoke test and one complete Runner execution |
| 8.1–8.6: controller, SLO, AIMD, progress and stale mode | Tasks 10–12 | unit matrix, WireMock tests and live throttle trace in one execution |
| 8.7: domain-aware ordering | Task 13 | unit tests plus positive 2-1-1 and negative 1-1-1 task timelines |
| 9: Load Generator | Tasks 3–4 | schedule tests, live Kafka smoke and independent p99 recalculation |
| 10–11: Runner, UI, monitoring and lifecycle | Tasks 5–8 | MVC/client tests, state-machine tests and complete result directory after success/error/stop |
| 12: versioned YAML | Tasks 1 and 5–7 | strict deserialization, normalized `experiment.json`, UI/script equivalence test |
| 13–14: resource control and calibrated stand | Task 9 | tc/cgroup checks, iperf3/fio/Kafka/host reports and tolerance gate |
| 15: result storage | Tasks 5 and 15 | atomic writer tests, five required files and readable documented example |
| 16: error handling | Tasks 4–6, 8–12 and 14 | injected component failures, fallback decisions and verified cleanup |
| 17: test plan and measured indicators | Tasks 1–15 | module, application, integration, system and analysis tests |
| 18: twelve readiness criteria | Task 14 and final checklist | one PASS/FAIL line and artifact link for each criterion |
| 19–20: repository structure and implementation stages | file map, dependency graph and nine-month calendar | monthly reproducible checkpoint artifacts |
| 21: risks | Tasks 4, 8, 9, 13–15 | observation threshold, host load, calibration gates, control scenario and pilot campaign |
| 22: fixed decisions | Global constraints and Tasks 6, 10–15 | variant matrix separates throttle, ordering and combined method |

## Final verification checklist

- [ ] `./gradlew test` проходит в `experiment-platform`.
- [ ] `./gradlew :cruise-control:test` проходит в fork.
- [ ] Dev stand повторно поднимается и очищается без ручных операций.
- [ ] Final profile поднимает шесть брокеров в трёх доменах.
- [ ] UI и script запускают один YAML с одинаковой нормализованной конфигурацией.
- [ ] Throttle меняется внутри одного Cruise Control execution.
- [ ] Потеря SLO-метрик приводит к `METRICS_STALE` и safe fallback.
- [ ] Отсутствие прогресса приводит к `PROGRESS_GUARD`.
- [ ] Конфликт SLO/progress приводит к `CONSTRAINTS_UNSATISFIABLE` без полной остановки recovery.
- [ ] Risk strategy меняет только порядок `PENDING` tasks.
- [ ] Успех, ошибка, stop и restart Runner заканчиваются проверенной cleanup.
- [ ] Каждый run содержит `experiment.json`, `metrics.csv`, `decisions.jsonl`, `events.log`, `summary.json`.
- [ ] Минимум пять повторов каждой финальной комбинации обработаны одним analysis pipeline.
- [ ] Вывод диплома разделяет эффект throttle, ordering и полной комбинации.
