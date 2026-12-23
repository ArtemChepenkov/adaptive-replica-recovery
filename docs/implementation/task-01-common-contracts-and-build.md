# Task 1. Общие контракты и сборка Java-платформы

Дата выполнения: 2026-09-14  
Статус: завершено  
План: [2026-09-10-adaptive-replica-recovery.md](../superpowers/plans/2026-09-10-adaptive-replica-recovery.md)

## Цель этапа

Создать собираемый фундамент экспериментальной платформы: Gradle multi-project, общие модели конфигурации и метрик, строгую валидацию сценария и автоматические тесты. На этом этапе Kafka, Docker и Cruise Control не требуются.

## Полученная структура

В каталоге `experiment-platform` создан проект из трёх Gradle-модулей:

```text
experiment-platform/
├── common-model/
├── load-generator/
├── experiment-runner/
├── gradle/
│   ├── libs.versions.toml
│   └── wrapper/
│       ├── gradle-wrapper.jar
│       └── gradle-wrapper.properties
├── build.gradle.kts
├── settings.gradle.kts
├── gradlew
└── gradlew.bat
```

Назначение модулей:

- `common-model` — общие конфигурационные модели, DTO и валидатор;
- `load-generator` — заготовка будущего генератора пользовательской нагрузки;
- `experiment-runner` — заготовка будущего приложения управления экспериментами и UI.

В рамках Task 1 полностью реализован `common-model`. Остальные два модуля получили сборочную конфигурацию и будут наполнены кодом на следующих этапах.

## Настройка сборки

Созданы:

- корневые `settings.gradle.kts` и `build.gradle.kts`;
- `build.gradle.kts` каждого модуля;
- version catalog `gradle/libs.versions.toml`;
- Gradle Wrapper 8.14.3;
- конфигурация Java toolchain 17;
- единое использование JUnit Platform во всех Java-модулях.

В version catalog закреплены версии:

| Компонент | Версия |
|---|---:|
| Spring Boot | 3.5.6 |
| Spring Dependency Management | 1.1.7 |
| Kafka Clients | 4.0.0 |
| HdrHistogram | 2.2.2 |
| WireMock | 3.13.1 |
| Testcontainers | 1.21.3 |
| AssertJ | 3.27.3 |

`load-generator` подготовлен для использования Spring Boot Web, Kafka Client, HdrHistogram, WireMock и Testcontainers. `experiment-runner` подготовлен для Spring Boot Web, Thymeleaf, WireMock и Testcontainers.

## Подготовка Java 17

В WSL2 обнаружены системная Java 21 и устаревший системный Gradle 4.4.1. Для независимости проекта от системного Gradle создан wrapper версии 8.14.3.

Java 17 отсутствовала, поэтому подключён Gradle Foojay toolchain resolver. Gradle автоматически установил:

```text
Eclipse Temurin JDK 17.0.20.1+1
/home/artem/.gradle/jdks/eclipse_adoptium-17-amd64-linux.2
```

Итоговая схема запуска:

```text
Gradle runtime:       системная Java 21
Компиляция проекта:   Java toolchain 17
Версия Gradle:        8.14.3
```

Основные адреса Maven Central возвращали HTTP 403 из WSL2. Для разрешения тех же артефактов Maven Central в `settings.gradle.kts` настроен доступный Google-hosted mirror. Версии зависимостей при этом не изменялись.

## Общие модели

Исходники находятся в:

```text
experiment-platform/common-model/src/main/java/
└── ru/nsu/replicarecovery/model/
```

### ExperimentSpec

`ExperimentSpec` является корневым неизменяемым описанием одного эксперимента:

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
```

Он объединяет версию схемы, название, timeout, seed, пользовательский SLO, нагрузку, настройки восстановления, ресурсный профиль и управляемый отказ.

### SloSpec

`SloSpec` содержит:

- предел p99 задержки записи;
- максимально допустимую долю ошибок;
- допустимое время нарушения SLO;
- допустимую площадь превышения SLO.

Последние два параметра задают бюджет нарушения SLO для итогового сравнения методов.

### LoadSpec, LoadMode и LoadSegment

Поддерживаемые режимы нагрузки:

```text
CONSTANT
STEP
BURST
SCHEDULED
```

`LoadSpec` задаёт режим, размер сообщения и последовательность временных сегментов. `LoadSegment` содержит длительность и требуемое число запросов в секунду.

Список сегментов копируется через `List.copyOf`, поэтому модель нельзя изменить через переданный в конструктор mutable-список.

### RecoverySpec

`RecoverySpec` содержит все параметры будущего метода:

- название throttle policy;
- включение адаптивного throttle;
- включение риск-ориентированного порядка;
- initial, minimum и maximum throttle;
- аддитивный шаг увеличения;
- максимальное изменение за один цикл;
- коэффициент мультипликативного уменьшения;
- управляющий интервал;
- окно метрик;
- допустимое время устаревания метрик;
- безопасный throttle при потере метрик;
- границу здоровой зоны SLO;
- число здоровых окон перед увеличением;
- минимальное число наблюдений;
- cooldown;
- progress floor;
- минимальную допустимую скорость прогресса;
- число окон без прогресса;
- требуемое количество копий;
- требуемое количество доменов отказа.

Параметры вынесены в модель, чтобы в следующих задачах их можно было задавать через YAML без изменения кода алгоритма.

### ResourceSpec и ResourceProfileChange

`ResourceSpec` задаёт начальный профиль стенда и расписание его изменения. Каждый `ResourceProfileChange` содержит смещение от начала эксперимента и имя нового профиля.

Пример будущего расписания:

```text
00:00  normal
05:00  network-constrained
15:00  normal
```

Список изменений защищён через `List.copyOf`.

### FaultSpec и FaultAction

`FaultSpec` задаёт действие, цель и момент выполнения отказа. Поддерживаемые действия:

```text
STOP_BROKER
KILL_BROKER
RESTART_BROKER
ISOLATE_BROKER
ISOLATE_DOMAIN
LIMIT_NETWORK
ADD_LATENCY
ADD_PACKET_LOSS
LIMIT_DISK
```

### ExperimentState

Зафиксированы состояния жизненного цикла Runner:

```text
CREATED
VALIDATING
PREPARING
WARMING_UP
RUNNING
STOPPING
CLEANING_UP
COMPLETED
FAILED
CANCELLED
```

Правила переходов между состояниями будут реализованы в Task 5.

### LoadMetricsSnapshot и ControlSettingsSnapshot

`LoadMetricsSnapshot` представляет агрегированные метрики нагрузки:

- границы окна и время формирования;
- число запросов;
- p50, p95 и p99;
- количество и долю ошибок;
- предложенную и фактическую интенсивность;
- объём отправленных данных;
- количество незавершённых запросов;
- SLO и настройки восстановления активного запуска.

Поля перцентилей имеют тип `Double`, поэтому при отсутствии измерений могут принимать `null`. Это позволяет отличить отсутствие данных от реальной нулевой задержки.

`ControlSettingsSnapshot` объединяет `SloSpec` и `RecoverySpec`. В следующих задачах Load Generator будет возвращать этот объект вместе с метриками, чтобы Cruise Control получал настройки конкретного эксперимента без перезапуска.

## Валидация сценария

`ExperimentSpecValidator` централизованно проверяет конфигурацию до запуска стенда.

Проверяются:

- наличие конфигурации;
- `schemaVersion == 1`;
- непустое имя;
- положительный timeout;
- положительный предел p99;
- доля ошибок в диапазоне от 0 до 1;
- корректный бюджет нарушения SLO;
- наличие режима и расписания нагрузки;
- положительные размер сообщения, длительность сегментов и RPS;
- корректные границы throttle;
- нахождение initial, safe fallback и progress floor внутри min/max;
- коэффициент уменьшения строго между 0 и 1;
- положительные управляющие интервалы и счётчики окон;
- корректная граница здорового SLO;
- положительное минимальное число наблюдений;
- положительные требования к копиям и доменам;
- условие `requiredDomains <= requiredCopies`;
- наличие ресурсного профиля;
- неотрицательное и упорядоченное расписание ресурсных профилей;
- наличие действия и цели отказа;
- выполнение отказа до timeout эксперимента.

Ошибки возвращаются с конкретной причиной, например:

```text
Unsupported schemaVersion: 2
initialThrottleMiBps must be between minThrottleMiBps and maxThrottleMiBps
resource schedule must be ordered by non-negative offset
```

Строгая обработка неизвестных полей YAML будет подключена в `ExperimentSpecLoader` в Task 5.

## Тестирование

Тесты находятся в:

```text
experiment-platform/common-model/src/test/java/
└── ru/nsu/replicarecovery/model/
    ├── ExperimentSpecValidatorTest.java
    └── Fixtures.java
```

Работа выполнена по TDD.

Сначала были созданы тесты при отсутствующих production-классах. Первый запуск ожидаемо завершился 49 ошибками компиляции `cannot find symbol` для `ExperimentSpec`, `RecoverySpec`, `ExperimentSpecValidator` и остальных моделей.

После реализации выполнены восемь проверок:

1. корректная конфигурация принимается;
2. неизвестная версия схемы отклоняется;
3. initial throttle вне min/max отклоняется;
4. пустое имя отклоняется;
5. некорректная нагрузка отклоняется;
6. некорректный SLO отклоняется;
7. неупорядоченное расписание ресурсов отклоняется;
8. safe fallback вне min/max отклоняется.

Результат тестов:

```text
Tests:    8
Failures: 0
Errors:   0
```

HTML-отчёт создаётся в:

```text
experiment-platform/common-model/build/reports/tests/test/index.html
```

## Команды проверки

Команды выполняются внутри WSL2:

```bash
cd /mnt/c/diplom/experiment-platform

./gradlew :common-model:test
./gradlew projects
./gradlew test
./gradlew -q javaToolchains
```

Полученные результаты:

```text
./gradlew :common-model:test  BUILD SUCCESSFUL
./gradlew projects            найдены ровно три модуля
./gradlew test                BUILD SUCCESSFUL
Java toolchain                Eclipse Temurin JDK 17.0.20.1+1
```

Полный `./gradlew test` не обращается к Kafka или Docker. В `load-generator` и `experiment-runner` пока нет исходников и тестов, поэтому Gradle корректно сообщает для них `NO-SOURCE`.

## Дополнительные файлы

В корне проекта создан `README.md`, содержащий назначение проекта, требования к среде, будущие команды управления стендом и ссылки на спецификацию и план.

Создан `.gitignore`, исключающий:

- `.gradle` и каталоги `build`;
- результаты экспериментов;
- большие калибровочные данные;
- IDE-файлы;
- JVM crash dumps.

Для небольшого документированного примера результатов предусмотрено исключение `docs/experiments/example-result`.

## Итог

После Task 1 получен самостоятельно собираемый фундамент проекта:

| Результат | Состояние |
|---|---|
| Gradle multi-project | готов |
| Gradle Wrapper 8.14.3 | готов |
| Java 17 toolchain | готов |
| Общие конфигурационные records | готовы |
| Модель метрик | готова |
| Валидатор сценария | готов |
| Модульные тесты | 8 из 8 проходят |
| Зависимость проверки от Kafka и Docker | отсутствует |

Все семь шагов Task 1 отмечены выполненными в плане. Git-коммиты не создавались. Следующий этап — Task 2: развёртывание базового стенда Kafka и исходного Cruise Control.
