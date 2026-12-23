# Task 8 — служебный мониторинг

## Результат и границы

К стенду подключены JMX Exporter и Prometheus. Runner собирает диагностический
снимок по каждому брокеру, состояние Executor и число активных действий,
сохраняет данные вместе с пользовательскими и восстановительными измерениями.

Мониторинг служит для объяснения результатов. Он не заменяет Load Generator
как источник пользовательского p99/доли ошибок и не подменяет сигналы риска
или прогресса восстановления. Контроллер самого метода — Tasks 12–13.

Работа выполнена в подготовленной ветке `lab-monitoring`. Ветки, staging,
коммиты и push не создавались. Исходники submodule Cruise Control не изменены.

## Инфраструктура

- Kafka 4.0.0 и Cruise Control запускают Java agent JMX Exporter 1.4.0.
  JAR загружается из официального release и проверяется по SHA-256.
- Exporters слушают внутренний порт 9404 без публикации на хост.
  Kafka agent подключается только к серверному JVM, не к healthcheck/admin CLI.
- Prometheus 3.5.1 опубликован на localhost:9091. Scrape/evaluation — 5 секунд,
  timeout scrape — 3 секунды, retention — 24 часа, отдельный Docker volume.
- dev targets: 4 брокера и Cruise Control; final targets: 6 брокеров и Cruise Control.
  Неиспользуемые final-брокеры не создают down targets в dev.
- `lab-up.sh` выбирает набор targets и запускает Prometheus после Kafka/CC.
  Для прямых Compose-команд набор выбирается `MONITORING_PROFILE=dev|final`.

Экспортируются клиентские и репликационные байты, задержки Kafka requests,
число недореплицированных партиций, follower lag, действия Executor по типу и
состоянию, счётчики/скорость завершённых перемещений. Точные имена и источники:
[контракт мониторинга](../../infrastructure/monitoring/README.md).

Kafka BytesOutPerSec не включает follower traffic. Recording rules складывают
клиентский и репликационный payload. Reassignment отдельно не прибавляется:
он уже включён в репликационный трафик. Это не полный трафик физического NIC.

## Сборщик Runner

Новые классы находятся в
`experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/metrics/`:

| Класс | Назначение |
|---|---|
| MonitoringSnapshot | timestamp, available, карты CPU/памяти/сети/диска по broker ID, URP, active actions, Executor state, errors |
| MonitoringCollector | Объединение источников, 5-секундный cache, общий deadline 3 секунды |
| PrometheusMonitoringSource | Один запрос range-vector `[15s]`, проверка matrix, свежести и exporter up |
| DockerStatsSource | Только read-only `docker ps`/`docker stats` без shell; выбор проекта по Compose label |
| CruiseControlMonitoringSource | Read-only `/state?json=true`, независимо от отслеживания управляемого восстановления |

Prometheus-серии преобразуются в карты по broker_id. Некорректные, устаревшие,
будущие, повторяющиеся серии и сброс counters не превращаются в нули.
Проверка `up` не позволяет свежей recording rule замаскировать умерший exporter.
Скорость Kafka payload вычисляется по двум последним samples счётчика.
Активные replica actions суммируют in-progress/aborting для inter/intra-broker
replica tasks; leadership и pending tasks в это число не входят.

Docker CPU берётся в процентах Docker (100 % соответствует одному CPU), память —
в байтах из MemUsage, скорость записи — по разности BlockIO между наблюдениями.
При первом наблюдении, смене контейнера, сбросе counters или слишком длинном
разрыве baseline считается неизвестным. Исчезнувший брокер не становится нулём.

Сбор источников параллельный, с общим deadline 3 секунды и отменой незавершённых
вызовов. Для служебного HTTP используется один запрос с timeout 2 секунды;
контракты retry остальных клиентов Task 6 не изменены. `docker stats --no-stream`
имеет timeout 2,9 секунды, а общий deadline всё равно ограничивает сбор 3 секундами.
Процессы Docker при timeout уничтожаются; произвольные команды API не принимаются.

`available=true` требует всех ожидаемых broker ID и обязательных сигналов.
При частичном отказе известные значения сохраняются, неизвестные отсутствуют,
причины записываются в errors. Агрегаты CPU mean / network sum / disk sum
выдаются только при полном покрытии соответствующей карты.

## Сохранение и обработка отказов

ResourceMetrics и ExperimentMetricRow расширены nullable MonitoringSnapshot.
Старые конструкторы сохраняются. В metrics.csv первые 13 колонок не меняются,
последняя 14-я `monitoringSnapshot` содержит quoted compact JSON с CSV-экранированием.
Чтение старого 13-колоночного CSV остаётся поддержано; неизвестный снимок не
реконструируется из агрегатов. Пять файлов результата не изменились.

Координатор записывает MONITORING_UNAVAILABLE и продолжает опыт при доступных
SLO-метриках и состоянии восстановления. Summary учитывает `snapshot.available`
в diagnosticDataComplete: частичные карты не становятся полной диагностикой
из-за наличия трёх старых агрегатов. Расчёт пользовательских показателей не менялся.

## Настройки

Обычный Runner использует реальный мониторинг. Ожидаемые broker IDs —
`MONITORING_BROKER_IDS=1,2,3,4` по умолчанию; при final нужно явно указать
`1,2,3,4,5,6`. COMPOSE_PROJECT_NAME должен совпадать со стендом.
PROMETHEUS_URL и CRUISE_CONTROL_URL задают HTTP-адреса.

В test-lab по умолчанию остаётся прежняя имитация без внешнего I/O.
Для контрольной точки Task 8 включается только read-only диагностика:

```bash
# из experiment-platform, после сборки bootJar
java -jar experiment-runner/build/libs/experiment-runner-0.1.0-SNAPSHOT.jar \
  --spring.profiles.active=test-lab --server.port=18080 \
  --runner.test-lab.live-monitoring=true --runner.test-lab.recovery-polls=30
```

Нагрузка, отказы и восстановление при этом имитационные; Kafka не останавливается
и реальные перемещения не запускаются. Только ресурсная диагностика реальная.

## Проверки

```bash
# из experiment-platform
bash ./gradlew test :experiment-runner:bootJar --no-daemon --console=plain
# из корня проекта, после lab-up dev
bash infrastructure/tests/monitoring-smoke.sh dev <fresh-evidence-directory>
# при работающем Runner test-lab + live-monitoring + recovery-polls=30
RUNNER_API_URL=http://localhost:18080 bash infrastructure/tests/monitoring-outage-smoke.sh \
  <fresh-evidence-directory> <runner-results-root>
```

WireMock-тесты проверяют matrix, per-broker values, пустые/устаревшие данные,
non-finite значения, сброс counters, exporter up, ограничение retries, частичный
отказ и cache. Docker parser проверен на read-only командный контракт, единицы,
разницу counters и пропавший брокер. CSV-тесты проверяют JSON с запятыми,
кавычками/переносами, round-trip и старый формат. Summary-тест не позволяет
объявить частичный снимок полным при здоровых агрегатах.

Окончательный JAR проверен общим прогоном: BUILD SUCCESSFUL за 1 минуту 50 секунд,
192 Java-теста (137 Runner, 46 Load Generator, 9 common-model), failures/errors/skipped — 0.
Runner протестирован повторно после исправления timeout Docker; неизменённые
common-model/Load Generator — UP-TO-DATE после предыдущих успешных прогонов.
JUnit XML, список suites и SHA-256 JAR сохранены в `test-summary.json` и `junit/`.

Реальный dev-стенд поднят штатным `lab-up.sh dev`. Smoke подтвердил четыре Kafka
exporters и Cruise Control, точные имена метрик, здоровые target identities,
5-секундный scrape и retention 24 часа. Promtool проверил config и обе recording rules.
final-конфигурация проверена через Compose config/targets; шесть брокеров в этой
задаче не запускались. Журнал первой проверки — `monitoring-smoke.log`.

Контрольная точка с реальной остановкой Prometheus прошла на опыте
`195e59d2-9e36-4267-8ae5-389527c59828`:

- сначала получены полные диагностические снимки по брокерам 1–4;
- остановлен только Prometheus, брокеры/CC продолжают работать;
- новые снимки после остановки содержат PROMETHEUS_UNAVAILABLE, сеть/URP неизвестны;
- оконный p99 имитационного генератора остаётся 90 мс, восстановительные сигналы
  продолжают поступать, итог — COMPLETED с успешной очисткой;
- diagnosticDataComplete=false, MONITORING_UNAVAILABLE присутствует, сохранены пять файлов;
- Prometheus снова запущен, проверена готовность `/-/ready`, повторный
  `monitoring-smoke.sh` подтвердил восстановление всех targets и метрик.

В итоговом CSV 30 строк: 5 с полными снимками и 20 с ошибкой Prometheus после
зафиксированного времени остановки. Стандартный csv parser Python независимо
подтвердил 14 колонок и корректный вложенный JSON. Это исключает ложное прохождение
контрольной точки только за счёт начального неизвестного disk baseline.

Доказательства — `docs/experiments/task8-evidence/`: `outage-smoke-final.log`,
`outage-smoke-final/result/`, `outage-files-verification.json`, `monitoring-restored/`.
После проверок Runner и сервисы Compose-проекта штатно остановлены; Docker volumes
с данными сохранены. Посторонние контейнеры не останавливались. Graceful shutdown
Runner подтверждён в `runner-http-final.log`.

### Исправления, найденные при проверке

Ревью выявило исключение репликации из BytesOutPerSec: исправлено через отдельные
счётчики и recording rules. Реальный запуск выявил, что корректный первый
`docker stats` занимает 2,52–2,54 секунды; прежние 2,5 секунды ошибочно давали
DOCKER_UNAVAILABLE и сбрасывали baseline. Лимит поднят до 2,9 секунды при сохранении
общего бюджета 3 секунды. Первоначальный неуспешный checkpoint завершил только
свой fake-опыт как CANCELLED; Prometheus до исправления не останавливался.

Два первоначальных Gradle-запуска пересеклись в общей build-директории и вызвали
ошибку чтения output directory. Проверки повторены последовательно; окончательный
общий прогон успешен. Это была ошибка организации проверки, не изменение Gradle.

## Ограничения точности

- Docker CLI округляет MemUsage/BlockIO; вычисленная дисковая скорость квантуется.
  Это диагностическая оценка, не измерение физического диска и не калибровка Task 9.
- Первое измерение диска неполное до второго наблюдения. Такой интервал честно
  делает diagnosticDataComplete=false даже без отказа Prometheus.
- Снимок может повторяться из cache до 5 секунд, отказ обнаруживается при следующем
  сборе. Времена сохраняются, поэтому старый снимок отличим от нового измерения.
- Kafka JMX request latency не является пользовательским producer SLO.
- CC movement meter учитывает оценённые объёмы terminal tasks, включая aborted/dead,
  а не фактически скопированные байты; follower lag измеряется в offsets.
- Полнота диагностик оценивается относительно настроенного набора broker IDs.
  Поддержка конфигурации final не означает проверку промышленного окружения.

Документация и журналы локальные: действующий .gitignore исключает docs/.
