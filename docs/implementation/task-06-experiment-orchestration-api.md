# Task 6 — оркестрация эксперимента и REST API Runner

## Результат

Реализован координатор полного жизненного цикла опыта, HTTP API Runner,
клиенты Load Generator/Cruise Control/Prometheus и профиль `test-lab`.
Один YAML запускает опыт, создаёт каталог результатов и проходит через проверку,
подготовку, прогрев, отказ, восстановление, остановку нагрузки и очистку.

Работа выполнена в подготовленной пользователем ветке `experiment-orchestration-api`.
Ветки, коммиты, staging и push не создавались.

Контрольная точка этой задачи выполняется с имитационными адаптерами, как указано
в плане. Это проверка Runner и протоколов, а не эксперимент по эффективности метода.
Физический `DockerLabController` находится в Task 9; новые endpoints/параметры
Cruise Control — в Tasks 12–13. Обычный режим явно отклоняет неподдерживаемый стенд,
а неизвестные показатели восстановления не заменяет нулями или безопасным состоянием.

## Код

Все Java-компоненты находятся в `experiment-platform/experiment-runner/src/`.

| Компонент | Назначение |
|---|---|
| `lifecycle/ExperimentCoordinator` | Единственный worker, timeout/stop, poll, cleanup и итог |
| `client/LoadGeneratorClient`, `HttpLoadGeneratorClient` | Запуск, статус, метрики и остановка генератора |
| `client/CruiseControlClient`, `HttpCruiseControlClient` | Запуск и отслеживание конкретного User-Task-ID |
| `client/PrometheusClient`, `HttpPrometheusClient` | Необязательные ресурсные показатели |
| `client/HttpJsonTransport` | Конечные timeout, разбор JSON и ограниченные GET retries |
| `client/RecoveryControlStatus` | Состояние исполнения и известность телеметрии |
| `lab/LabController`, `LabValidation` | Контракт проверки, подготовки, отказа и очистки |
| `web/ExperimentApiController` | REST endpoints и ProblemDetail |
| `config/ScenarioCatalog` | Чтение YAML из настроенного каталога сценариев |
| `config/RunnerConfiguration` | Подключение HTTP-адаптеров и координатора |
| `config/TestLabConfiguration` | Явно включаемая имитация без Kafka, Docker и HTTP к внешним системам |

Добавлены `application-test-lab.yml`, `infrastructure/scenarios/runner-smoke.yaml`
и проверочный `infrastructure/tests/runner-api-smoke.sh`.
Хранилище Task 5 дополнено методами чтения metrics/events/decisions/summary.

## Жизненный цикл

```text
validate → prepare → load.start → warm-up → injectFault → recovery.start
→ poll load metrics/recovery/monitoring → load.stop → cleanup → summary
```

Worker последовательно переводит запись через состояния Task 5. При ошибке
планируется FAILED, при ручной остановке — CANCELLED; конечное состояние
сохраняется после попытки очистки. Итог обновляется через существующее атомарное
хранилище, а конец измерений отделён от времени cleanup.

`fault.at` здесь задаёт длительность прогрева после принятого запуска генератора.
Фактическое внесение отказа и начало/завершение восстановления записываются отдельно.
Poll interval по умолчанию — 1 секунда. Он не меняет будущий интервал решений
контроллера Cruise Control в 10 секунд. Повтор одного и того же решения при poll
не создаёт новую запись decisions; учитывается, в частности, decisionTimestampMs.

Admission защищён `ReentrantLock.tryLock()`. Lock не передаётся между потоками:
worker единственный, а API проверяет его completion и состояние блокировки.
Пока активен опыт, cleanup или reset, второй start получает 409.

Timeout берётся из ExperimentSpec и отсчитывается монотонными часами.
Отдельный deadline прерывает заблокированный worker, в том числе во время HTTP.
Ручной stop прерывает ожидание прогрева/poll; до новых операций выполняются проверки.
Переход к cleanup синхронизирован с stop/deadline, чтобы запоздалое прерывание
не попало в очистку или следующий опыт на переиспользованном worker thread.

Завершение приложения запрашивает отмену и ограниченно ожидает финализацию,
а не просто оставляет daemon worker работать после закрытия Spring.
Непрерываемый сторонний I/O не объявляется успешно завершённой очисткой.

## Подтверждение очистки и reset

Для начатой или неоднозначно принятой нагрузки выполняется stop с проверкой
`cleanupComplete` и отсутствия outstanding requests. Для прерванного восстановления
выполняются stop и проверка неактивного исполнения. `LabController.cleanup()`
вызывается даже при ошибке удалённого запроса или сохранения результатов.

При неподтверждённой очистке следующий опыт блокируется. Reset разрешён только
без работающего опыта, заново проверяет удалённые операции и стенд. Исторический
FAILED генератора с подтверждённой очисткой допускается при reset: это не активная
нагрузка. Если предыдущий результат не удалось финализировать из-за I/O, reset
должен также сохранить его FAILED до разрешения нового опыта.

После рестарта проверяются и незавершённые записи, и старые конечные результаты
с неуспешной очисткой. Они не делают приложение готовым автоматически: требуется
повторное подтверждение базового состояния. Старый immutable summary при этом
не переписывается. Неуспешный startup/reset остаётся явной ошибкой.

## HTTP-клиенты

- Connect timeout — 3 с, deadline чтения полного ответа — 10 с.
- GET имеет максимум три попытки: исходная и две повторные, паузы 1 и 2 с.
  Пауза после последней попытки не добавляется. Это конкретизация неоднозначной
  записи плана о трёх попытках и последовательности пауз 1/2/4.
- POST запуска и остановки автоматически не повторяются.
- Неполный/неверный JSON и неконечные числа не превращаются в здоровые нули.
- Параметры SLO/recovery генератор получает вместе с load и seed.

Cruise Control получает initial rate в байтах/с (`MiBps × 1048576`), флаг
`recovery_control`, а risk strategy включается только при riskOrderingEnabled.
Захватывается User-Task-ID. COMPLETED означает завершение именно этой задачи
и одновременно свободный Executor; один HTTP 200 этого не доказывает.

После сетевой неопределённости или ответа без task ID клиент не повторяет start
и не подтверждает cleanup наугад. Явный отказ 4xx, кроме timeout 408,
не оставляет ложную неопределённость. При отсутствии локально отслеживаемого ID
проверяются также активные User Tasks: незавершённый POST не считается безопасным
только потому, что Executor пока свободен. Диагностические GET этому не мешают.

Расширенная телеметрия считывается из recovery_control. Пока её нет,
remaining/progress/critical/safe остаются неизвестными. Координатор завершает
такой измеряемый запуск с ошибкой, а не записывает вымышленные значения.

Prometheus — вспомогательный источник. Ошибка, пустой vector или отсутствие series
дают null ресурсные значения и предупреждение MONITORING_UNAVAILABLE;
пользовательские метрики и восстановление продолжают обрабатываться.
Запросы CPU/network/disk настраиваются; окончательные имена series согласуются в Task 8.

## REST API

| Запрос | Результат |
|---|---|
| `POST /api/experiments` | YAML или JSON, ответ 202 `{id,state}` |
| `GET /api/experiments` | Список записей |
| `GET /api/experiments/{id}` | Состояние и нормализованная конфигурация |
| `POST /api/experiments/{id}/stop` | 202 до окончания; 200 для конечного состояния |
| `GET /api/experiments/{id}/metrics` | Poll-строки |
| `GET /api/experiments/{id}/events` | `{events,decisions}` |
| `GET /api/profiles` | YAML-тексты из настроенного каталога |
| `POST /api/lab/reset` | Подтверждённый cleanup; 409 при активном опыте |

Ошибки используют `application/problem+json`: неверная конфигурация — 400
с полем и причиной, неизвестный ID — 404, занятый контур — 409,
неподтверждённый reset — 503, внутренняя ошибка — 500 без выдачи stack trace в ответе.
ID не являются путями. Каталог сценариев содержит только обычные `.yaml`/`.yml`;
symlink и произвольные пути из запроса не используются. Shell-команды API не принимает.

## Запуск test-lab

```bash
cd /mnt/c/diplom/experiment-platform
bash ./gradlew :experiment-runner:bootJar
java -Xmx256m -jar experiment-runner/build/libs/experiment-runner-0.1.0-SNAPSHOT.jar \
  --spring.profiles.active=test-lab --server.port=18080 \
  --runner.results-directory=/mnt/c/diplom/results/test-lab
```

В другом терминале из корня проекта:

```bash
curl --fail -X POST -H 'Content-Type: application/x-yaml' \
  --data-binary @infrastructure/scenarios/runner-smoke.yaml \
  http://localhost:18080/api/experiments
curl --fail http://localhost:18080/api/experiments
RUNNER_API_URL=http://localhost:18080 bash infrastructure/tests/runner-api-smoke.sh \
  results/runner-api-smoke/example results/test-lab
```

Для повторного smoke нужно выбрать новый каталог доказательств.
Данные профиля test-lab — искусственные: событие SIMULATED_TEST_LAB_NO_PHYSICAL_INFRASTRUCTURE,
simulated decisions и отдельный каталог результатов явно обозначают режим.
Сценарий использует `resources.profile: test-lab-only`, чтобы не выдавать его
за калиброванный реальный профиль. Эти результаты не входят в сравнение методов.

Настройки: `RUNNER_HTTP_PORT`, `RUNNER_RESULTS_DIRECTORY`, `RUNNER_SCENARIOS_DIRECTORY`,
`RUNNER_POLL_INTERVAL`, `RUNNER_CLEANUP_TIMEOUT`, `LOAD_GENERATOR_URL`,
`CRUISE_CONTROL_URL`, `PROMETHEUS_URL`. По умолчанию API привязан к localhost:8080.
Проверки ниже запускались на 18080, чтобы не занимать обычный порт.

## Проверки

Подтверждены ожидаемые падения до реализации координатора. Затем проверены
координатор, API и настоящие локальные HTTP-соединения через WireMock:
timeout полного тела, ограниченные retries, POST без повтора, task ownership,
свободный Executor с незавершённой задачей, отсутствие телеметрии,
отмена/timeout, восстановление после ошибки сохранения и verified reset.

Для WireMock использован standalone test artifact: обычная зависимость конфликтовала
с версией Jetty из dependency management Spring Boot. Это изменение относится
к тестовой среде; production-клиенты используют JDK HttpClient.

Общий прогон `bash ./gradlew test :experiment-runner:bootJar --no-daemon --console=plain`
завершился BUILD SUCCESSFUL за 1 минуту 29 секунд. Всего 172 теста:
117 Runner, 46 Load Generator и 9 common-model; failures/errors/skipped — 0.
Runner пересобран и протестирован; неизменённые common-model и Load Generator
получили UP-TO-DATE на основании предыдущего успешного прогона.
JUnit XML, SHA-256 JAR, список suites и журнал общего прогона находятся в
[task6-evidence](../experiments/task6-evidence/), сводка — `test-summary.json`.
HTTP smoke проверяет реальный запущенный Runner JAR через curl, но адаптеры в нём
имитационные. Подтверждаются COMPLETED, ранняя CANCELLED без fault/recovery,
конфликты 409, неверный YAML 400, неизвестный ID 404, reset и ровно пять файлов.
Конечный JAR перепроверен после исправлений защиты рестарта:
`http-smoke-final.log` содержит PASS. Завершённый опыт —
`6d346abf-453f-469e-9e70-36a9888063fe`, остановленный —
`f18c626e-4122-4b5c-ae5e-3204c78c97f9`. В завершённом опыте 3 строки метрик,
3 решения, успешная очистка и ровно пять файлов результата.
HTTP-ответы и копия результата сохранены в `http-smoke-final/`.
После проверки запущенный для неё Runner на 18080 штатно остановлен;
в журнале подтверждён graceful shutdown.

Документация и доказательства сохраняются локально: действующий `.gitignore` исключает `docs/`.
