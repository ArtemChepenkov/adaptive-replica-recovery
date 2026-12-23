# Task 5 — состояния Runner и файловые результаты

## Результат и границы задачи

Реализован фундамент Experiment Runner: загрузка и нормализация YAML, автомат
состояний, файловое хранилище, расчёт summary и обработка незавершённых запусков
после рестарта. Создана точка входа Spring Boot и собран исполняемый JAR.

Работа выполнена в существующей ветке `master` с прямого разрешения пользователя
28.10.2026. Ветки не создавались и не переключались; коммиты, staging и push не выполнялись.

Оркестрация Kafka, HTTP API Runner и настоящий адаптер стенда относятся к Task 6.
В этой задаче физические ресурсы Kafka/Docker не изменялись: cleanup проверялся
через тестовый порт. Отсутствующий реальный адаптер не подменяется успешной заглушкой.

## Компоненты

Основные файлы находятся в `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/`.

| Компонент | Что делает |
|---|---|
| `ExperimentRunnerApplication` | Собирает Runner и запускает проверку незавершённых опытов до готовности приложения |
| `config/ExperimentSpecLoader` | Проверяет YAML и schemaVersion, добавляет defaults, возвращает immutable ExperimentSpec |
| `domain/ExperimentRecord` | Хранит конфигурацию, состояние, запланированный итог, причину и фактические временные отметки |
| `domain/ExperimentOutcome` | Разделяет планируемые COMPLETED/FAILED/CANCELLED и состояние выполнения |
| `lifecycle/ExperimentStateMachine` | Проверяет допустимые переходы |
| `results/ExperimentResultStore` | Контракт операций с результатами |
| `results/FileExperimentResultStore` | Создаёт и обновляет каталог опыта с блокировкой на его ID |
| `results/ExperimentMetricRow` | Одна строка poll-метрик с явными единицами измерения |
| `results/SummaryCalculator`, `ExperimentSummary` | Вычисляют и описывают итоговые показатели |
| `lifecycle/RestartRecovery` | Находит незавершённые опыты, вызывает cleanup, сохраняет FAILED |
| `lab/LabController`, `CleanupResult` | Минимальный порт очистки и её явный результат |

В version catalog и зависимости Runner добавлен Jackson YAML. `bootRun` использует
рабочую директорию `experiment-platform`; настройки находятся в `application.yml`.

## Загрузка конфигурации

```java
ExperimentSpec spec = new ExperimentSpecLoader().load(pathToYaml);
// Для текста: load(String yaml).
```

Сначала читается JsonNode и проверяется целочисленный `schemaVersion: 1`.
Строка `"1"`, число `1.5`, неизвестная версия, дубликаты ключей и несколько
YAML-документов не принимаются. Затем заполняются отсутствующие необязательные поля,
выполняется строгое преобразование в records и общий `ExperimentSpecValidator`.

Неизвестные поля, explicit null, неверные типы, дробные значения целочисленных полей,
строковые boolean и числа вместо Duration отклоняются. Поддерживаются длительности
с единицами (`30m`, `10s`, `500ms`) и ISO (`PT30M`, `PT10S`).
Явно заданные false и числовые значения сохраняются.

Основные defaults:

| Поле | Значение |
|---|---|
| `seed` | 20260910 |
| `slo.maxViolationTime` | PT2M |
| `slo.maxViolationAreaMsSeconds` | 1000 |
| `resources.schedule` | пустой список |
| `adaptiveThrottleEnabled` | true для AIMD, иначе false |
| `riskOrderingEnabled` | true |
| `additiveStepMiBps`, `maxChangeMiBps` | 5, 20 |
| `multiplicativeDecrease` | 0.7 |
| `controlInterval`, `metricsWindow`, `staleGrace` | PT10S, PT60S, PT30S |
| `safeFallbackThrottleMiBps` | заданный initialThrottleMiBps |
| `healthySloRatio`, `healthyWindows`, `minimumObservations` | 0.85, 2, 100 |
| `cooldown` | PT20S |
| `progressFloorMiBps`, `minProgressMiBps`, `noProgressWindows` | 5, 1, 3 |
| `requiredCopies`, `requiredDomains` | 3, 3 |

В recovery обязательны policy и initial/min/max throttle. Defaults не подгоняются
молча под нестандартные границы: например, при minThrottleMiBps > 5 нужно явно
задать допустимый progressFloor. Это параметры разработки, а не калибровка стенда.

## Состояния и итог

Нормальный путь:

```text
CREATED → VALIDATING → PREPARING → WARMING_UP → RUNNING
→ STOPPING → CLEANING_UP → COMPLETED
```

`planOutcome(id, FAILED, reason)` сохраняет намерение завершить опыт с ошибкой
и переводит его в CLEANING_UP. CANCELLED проходит через STOPPING.
Само намерение ещё не является конечным состоянием.

`finish(id, cleanup)` допускается только в CLEANING_UP и после попытки очистки.
Обычный успех не может пропустить фазы выполнения, а ошибку нельзя заменить успехом.
При неуспешной очистке итог — FAILED; для обычного запуска причина становится
`CLEANUP_FAILED`. Уже установленная причина исходной ошибки, например RUNNER_RESTART,
сохраняется вместе с отдельным результатом cleanup.

Конечные состояния неизменяемы. Повторный finish возвращает уже сохранённый summary,
а новые append и переходы завершённого опыта отклоняются.

## Каталог результата

```text
results/<experiment-id>/
  experiment.json
  metrics.csv
  decisions.jsonl
  events.log
  summary.json
```

Create создаёт конфигурацию и три append-файла; summary появляется при finish.
`experiment.json` — envelope со schemaVersion, ID, полным нормализованным объектом
`spec` и метаданными состояния. Использованные параметры находятся в `.spec`,
включая все defaults. Состояние сохраняется в этом же файле, шестого служебного файла нет.

`experiment.json` и `summary.json` пишутся через соседний `.tmp` и
`Files.move(ATOMIC_MOVE, REPLACE_EXISTING)`. Отсутствие поддержки атомарного rename
вызывает ошибку; неатомарная замена молча не используется. При finish сначала
сохраняется summary, затем конечный маркер в experiment.json. Сбой между ними
оставляет опыт незавершённым для последующей обработки.

Append защищён одной блокировкой на experiment ID. Решения и события — JSONL
с временными метками UTC; переносы строк в сообщении экранируются и не разбивают запись.
Metrics CSV содержит 13 колонок из `ExperimentMetricRow`. Отсутствующие p99 и
ресурсные значения сохраняются пустыми ячейками и читаются как null, а не нули.

ID ограничен буквами, цифрами, `_` и `-`, без путей и `..`. Повторный create не
перезаписывает существующий каталог. Параллельная работа нескольких процессов
Runner с одним каталогом не поддерживается; блокировки действуют внутри одного store.
Атомарная замена файлов не является гарантией fsync при отключении питания.

## Время и смысл summary

В записи опыта отдельно сохраняются:

- `createdAt` — создание опыта;
- `faultAt` — фактическое внесение отказа;
- `recoveryStartedAt`, `recoveryFinishedAt` — фактические границы операции восстановления;
- `measurementEndedAt` — конец измерений до cleanup;
- `updatedAt` — последняя запись состояния.

Времена отказа и восстановления не выводятся из расписания и не могут быть
перезаписаны другими значениями. Вход в STOPPING/CLEANING_UP фиксирует конец измерений.
Summary рассчитывает:

- полную длительность опыта, включая завершение и cleanup;
- recovery time только при наличии явной отметки завершения операции;
- time-to-safe по первому безопасному poll после отказа;
- наблюдаемые critical partition-seconds и отдельно missingRiskSeconds/riskDataComplete;
- время нарушения SLO по p99 или ошибкам и площадь превышения порога p99;
- min/max throttle и его среднее, взвешенное по времени;
- длительность наблюдаемой трассы, отсутствие latency и полноту ресурсной диагностики.

Из ряда оконных p99 нельзя восстановить глобальный p99 всех запросов. Поэтому
`produceP99Ms` явно помечен `MAX_WINDOW_P99` — максимум наблюдаемых оконных p99.
`errorRate` помечен `TIME_WEIGHTED_WINDOW_ERROR_RATE`, а не общей долей всех запросов.
Настоящие показатели на уровне запросов требуют сырого журнала генератора из Task 4.

Интегралы используют левое значение до следующего poll, обрезаясь по концу измерений.
Cleanup не увеличивает SLO area и экспозицию риска. Если первое наблюдение пришло
после faultAt, время до него отмечается как непокрытое, а наблюдаемый ноль риска
не объявляется полной экспозицией. Нулевой backlog не считается завершением
Executor: для recovery time нужна отдельная запись recordRecoveryFinished.
Time-to-safe имеет точность poll, не непрерывного наблюдения.

## Восстановление после рестарта

При инициализации приложения сканируются непосредственные каталоги с experiment.json.
Чужие каталоги, например журналы Load Generator, игнорируются. Завершённые опыты
проверяются на согласованность final state и summary и не переписываются.

Для незавершённого опыта записывается RUNNER_RESTART_DETECTED, сохраняется
plannedOutcome=FAILED/reason=RUNNER_RESTART, вызывается LabController.cleanup,
затем сохраняется конечный FAILED с результатом очистки. Начало/конец простоя
не угадываются: при отсутствии прежней отметки конца измерений используется
последний известный sample, без экстраполяции через время отключения Runner.

Оборванный CSV сохраняется без исправления чисел. Можно использовать валидный
префикс для FAILED-summary, при этом filesComplete=false и в событии указана
ошибка чтения метрик. Повреждённая конфигурация или невозможность писать audit
не отменяют попытку cleanup; приложение завершает старт с ошибкой.

Минимальные `LabController` и `CleanupResult` перенесены из Task 6, поскольку
нужны для этого шага. В Task 6 порт будет расширен и подключён к настоящему стенду.
Пока реальный адаптер отсутствует, его вызов завершается явной ошибкой:
Runner не выдаёт успешный cleanup и не становится готовым после неудачной очистки.

## Проверки 28.10.2026

Подтверждены ожидаемые красные проверки до реализации загрузчика, summary,
автомата и store. Затем выполнены компонентные и регрессионные проверки:

```bash
cd /mnt/c/diplom/experiment-platform
bash ./gradlew test :experiment-runner:bootJar --no-daemon --console=plain
```

Результат: BUILD SUCCESSFUL за 1 минуту 39 секунд. В актуальных JUnit-отчётах
124 теста, 0 ошибок и 0 пропусков: 69 Runner, 46 Load Generator, 9 common-model.
Common-model был UP-TO-DATE; Runner и Load Generator выполнились в общем прогоне.
Тесты checkpoint StateMachineTest/ResultStoreTest входят в этот общий набор.

Проверены strict YAML/defaults, переходы и запрет раннего успеха, пять файлов,
атомарная ошибка записи без конечного маркера, конкурентные CSV/JSONL append без
потери строк, независимые временные расчёты, cleanup-tail, неполная экспозиция,
рестарт через новый экземпляр store и настоящий Spring startup с тестовым портом.
Отсутствие адаптера проверено отдельным ожидаемо неуспешным startup.

Собранный JAR отдельно запущен под Java 17 с heap 256 MiB на демонстрационном
каталоге без HTTP и Kafka. Процесс успешно завершился с exit code 0.
Предупреждение Thymeleaf об отсутствии templates ожидаемо: UI относится к Task 7.

Исходные XML, журналы и сводка сохраняются в [task5-evidence](../experiments/task5-evidence/).

## Наглядный результат

[Демонстрационный summary](../experiments/task5-evidence/demo/simulated-task5/summary.json)
получен из контролируемой искусственной трассы, не из опыта на Kafka:

| Показатель | Результат |
|---|---:|
| Время измерений | 5 с |
| Полное время с cleanup | 15 с |
| Восстановление и time-to-safe | 2 с |
| Critical partition-seconds | 6 |
| Время нарушения SLO | 2 с |
| Площадь превышения p99 | 40 мс·с |
| Средний условный throttle | 14 байт/с |

Демонстрация помечена событием SIMULATED_TRACE_NOT_A_KAFKA_EXPERIMENT.
В CSV сохранены null ресурсы, diagnosticDataComplete=false.

Для нового экспортируемого примера нужно выбрать ещё не использованный каталог:

```bash
RUNNER_DEMO_DIRECTORY=/mnt/c/diplom/results/task5-demo \
  bash ./gradlew :experiment-runner:test --tests '*RunnerResultDemoTest' --rerun-tasks
```

В нём появится подкаталог simulated-task5 с пятью файлами. Отдельный запуск JAR
для проверки чтения завершённого примера:

```bash
java -Xmx256m -jar experiment-runner/build/libs/experiment-runner-0.1.0-SNAPSHOT.jar \
  --spring.main.web-application-type=none \
  --runner.results-directory=/mnt/c/diplom/results/task5-demo
```

Документация и доказательства остаются локальными: действующий `.gitignore` исключает `docs/`.
