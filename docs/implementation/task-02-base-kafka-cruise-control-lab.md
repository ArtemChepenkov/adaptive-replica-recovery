# Task 2 — базовый стенд

Отчёт о реализации Task 2. Журналы, исходные результаты тестов и состояния
стенда находятся в [docs/experiments/task2-evidence](../experiments/task2-evidence/).
Команды ниже выполняются из корня проекта.

## Состав

Kafka 4.0.0, KRaft; Cruise Control на коммите
`ad687d1cddcc735636195ae1945a8e0ccb9c48d9`. Адаптивного метода пока нет.
Cruise Control и metrics reporter собираются из одних исходников под Java 17.
Java на хосте для запуска стенда не нужна.

| Брокер | Роль | Стойка | Адрес с хоста | Профиль |
|---|---|---|---|---|
| broker-1 | broker/controller | zone-a | localhost:19092 | dev/final |
| broker-2 | broker/controller | zone-b | localhost:19093 | dev/final |
| broker-3 | broker/controller | zone-c | localhost:19094 | dev/final |
| broker-4 | broker | zone-a | localhost:19095 | dev/final |
| broker-5 | broker | zone-b | localhost:19096 | final |
| broker-6 | broker | zone-c | localhost:19097 | final |

Внутри Docker: broker-N:9092. Опубликованные порты привязаны к 127.0.0.1.
У каждого брокера отдельный именованный том. Сети recovery-zone-a/b/c обозначают
логические домены; общая backbone обеспечивает межброкерную связь. Отключение
только zone-сети НЕ изолирует брокер: для доменного отказа позже потребуется
воздействовать на все его интерфейсы. Физически независимых зон на одном ПК нет.

Heap брокера: 512 MiB; лимит: 1 GiB, 1 CPU. Cruise Control: heap 512 MiB,
лимит 1 GiB, 1 CPU. Рекомендуется 8 GiB Docker memory для dev и 10–12 GiB для final,
с дополнительным запасом при сборке. capacity.json содержит допущения разработки,
а не калибровку оборудования. Ограничения сети/диска и калибровка относятся к Task 9.

## Запуск в WSL2

Нужны Docker Desktop с WSL integration, Bash, curl, jq.

```bash
cd /mnt/c/diplom
# После клонирования дипломного репозитория:
git submodule update --init --recursive
# Необязательно:
cp infrastructure/.env.example infrastructure/.env
bash infrastructure/scripts/lab-up.sh dev
bash infrastructure/tests/compose-smoke.sh dev
curl --fail --silent 'http://localhost:9090/kafkacruisecontrol/state?json=true' | jq
```

Для шести брокеров используйте final в обоих скриптах. Перед переходом final → dev
выполните lab-down. Одновременные экземпляры не поддерживаются: имена zone-сетей
и порты фиксированы. Compose читает infrastructure/.env; переменные оболочки
имеют приоритет. CRUISE_CONTROL_PORT меняет порт API. Для увеличения таймаута:
`LAB_WAIT_TIMEOUT=600 bash infrastructure/scripts/lab-up.sh dev` (секунды).
CLUSTER_ID нельзя менять при сохранённых томах.

Создаются recovery-data: 24 партиции, RF=3, min.insync.replicas=2;
recovery-control: 1 партиция, RF=3. Создание идемпотентно; неверные параметры
существующего топика выявляет smoke-check. Он проверяет здоровье каждого брокера,
JSON API, параметры топиков и наличие трёх синхронных реплик у каждой партиции.

## Исходные тесты

До изменений исходников Cruise Control:

```bash
docker run --rm --name recovery-upstream-tests \
  --mount type=bind,source="$PWD",target=/workspace \
  --mount type=bind,source=/var/run/docker.sock,target=/var/run/docker.sock \
  --mount type=volume,source=recovery-gradle-cache,target=/root/.gradle \
  -e CONTAINER_HOST=host.docker.internal \
  -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal \
  -e KAFKA_IMAGE=apache/kafka:4.0.0 \
  -w /workspace/cruise-control eclipse-temurin:17-jdk-jammy \
  bash -c "sed -i 's/\\r$//' gradlew && bash ./gradlew :cruise-control:test -PcommitId=$(git -C cruise-control rev-parse HEAD) --no-daemon --max-workers=2 -PmaxParallelForks=2"
```

В test-наборе есть ExecutorTest, который поднимает Kafka через Testcontainers.
Поэтому при запуске Gradle внутри Docker нужен Docker socket и доступный из
контейнера адрес опубликованных портов. Эти параметры рассчитаны на Docker Desktop;
для другого Docker-host нужно заменить host.docker.internal его доступным адресом.
Штатный test также запускает Checkstyle и SpotBugs. Отчёт:
cruise-control/cruise-control/build/reports/tests/test/index.html.
Первая сборка скачивает Gradle и Maven dependencies.

После оформления submodule монтируется весь проект, чтобы относительная ссылка
`cruise-control/.git` находила `.git/modules/cruise-control`. `commitId` передаётся
явно: исходная Gradle-задача определения commit ID читает только каталог `.git`,
а не файл-ссылку. Эти изменения команды не означают повторного полного прогона
исходных тестов: фактические результаты предыдущих запусков приведены ниже.

## Базовый rebalance

HTTP 200 у state означает готовность API, а не модели: нужно накопить окна метрик
и создать трафик. Для базового наполнения:

```bash
docker compose -f infrastructure/docker-compose.yml exec -T broker-1 \
  /opt/kafka/bin/kafka-producer-perf-test.sh --topic recovery-data \
  --num-records 120000 --record-size 1024 --throughput 1000 \
  --producer-props bootstrap.servers=broker-1:9092 acks=all
```

Если кластер уже сбалансирован, подготовьте контролируемый перекос в зоне A.
Это подготовка тестовых данных, а не часть измеряемого rebalance:

```bash
mkdir -p docs/experiments/task2-evidence
python3 - <<'PY' > docs/experiments/task2-evidence/initial-assignment.json
import json
print(json.dumps({"version": 1, "partitions": [
    {"topic": "recovery-data", "partition": p, "replicas": [1, 2, 3]}
    for p in range(24)]}))
PY
docker compose -f infrastructure/docker-compose.yml cp \
  docs/experiments/task2-evidence/initial-assignment.json broker-1:/tmp/baseline-assignment.json
docker compose -f infrastructure/docker-compose.yml exec -T broker-1 \
  /opt/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server broker-1:9092 \
  --reassignment-json-file /tmp/baseline-assignment.json --execute
docker compose -f infrastructure/docker-compose.yml exec -T broker-1 \
  /opt/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server broker-1:9092 \
  --reassignment-json-file /tmp/baseline-assignment.json --verify
```

Дождитесь завершения подготовительных перемещений и обновления окон модели.
После появления валидных окон MonitorState:

```bash
mkdir -p docs/experiments/task2-evidence
curl --fail --silent 'http://localhost:9090/kafkacruisecontrol/state?json=true' \
  > docs/experiments/task2-evidence/state-before.json
curl --fail --show-error -D docs/experiments/task2-evidence/rebalance-headers.txt \
  -X POST 'http://localhost:9090/kafkacruisecontrol/rebalance?dryrun=false&json=true&replication_throttle=10485760&reason=baseline' \
  > docs/experiments/task2-evidence/rebalance.json
curl --fail --silent 'http://localhost:9090/kafkacruisecontrol/user_tasks?json=true' \
  > docs/experiments/task2-evidence/user-tasks.json
```

Ответ POST может содержать progress. Повторяйте POST с тем же User-Task-ID из
заголовка, чтобы получить результат той же задачи. Ожидайте Completed у user_tasks
и NO_TASK_IN_PROGRESS у ExecutorState, сохраните state-after.json.
Нулевое число перемещений не доказывает применение throttle при копировании.

## Повторный запуск

```bash
bash infrastructure/scripts/lab-down.sh
bash infrastructure/scripts/lab-up.sh dev
bash infrastructure/tests/compose-smoke.sh dev
```

lab-down удаляет контейнеры/сети, сохраняя все тома. Удаление данных в обычный цикл
не входит. При ошибке запуска: docker compose -f infrastructure/docker-compose.yml
logs --tail 100 и ps -a.

## Фактические проверки 26–27.10.2026

- PASS: smoke-check до реализации упал из-за отсутствующего docker-compose.yml.
- PASS: docker compose config --quiet.
- PASS: сборка двух образов из закреплённых исходников под Java 17.
- PASS: live smoke — четыре здоровых брокера, API, параметры топиков и ISR=3.
- PASS: отправлено 120000 сообщений по 1024 байта, модель получает метрики всех
  четырёх брокеров, покрытие партиций достигает 100%.
- PASS: baseline завершён, UserTask имеет статус Completed, ExecutorState —
  NO_TASK_IN_PROGRESS. Снятие broker throttle подтверждено на всех четырёх брокерах
  (`throttle-after.txt`). По журналу выполнены все 31 задача перемещения и 35 MiB.
- PASS: повторный цикл lab-down → lab-up dev → smoke dev без удаления томов
  (`smoke-restart.txt`). Все четыре брокера и API снова готовы, ISR=3.
- PASS: после завершения исходных тестов стенд восстановлен; итоговый smoke
  (`smoke-final.txt`) проходит, все пять сервисов здоровы. HTTP-заголовок
  Cruise-Control-Commit_Id совпадает с закреплённым коммитом
  (`state-final-headers.txt`, `state-final.json`). Стенд оставлен запущенным.
- PASS: после перезапуска сохранены идентификаторы обоих топиков; сумма конечных
  смещений recovery-data равна 120000 (`offsets-after-restart.txt`).
- PASS: Bash syntax, Compose config для dev и final (финальный профиль
  из шести брокеров проверен конфигурационно, live запускался dev).
- PASS: Checkstyle и SpotBugs.
- Полный JUnit-прогон модуля: 1122 теста, 1107 PASS, 14 FAIL при подготовке
  Docker-окружения ExecutorTest, 1 штатно пропущен. В команде контейнерного запуска
  не был передан Docker socket; исходный код тестов и приложения не менялся.
  Полный запуск имеет exitCode=1, его результат не считается полностью зелёным.
  Все 114 исходных XML сохранены в `upstream-full-results/`, счётчики —
  в `upstream-full-summary.json`, журнал — в `upstream-test.log`.
- PASS: пробный Docker-зависимый testSetRequestedExecutionProgressCheckIntervalMs
  с исправленной командой: BUILD SUCCESSFUL, exitCode=0
  (`executor-preflight.log`, `executor-preflight-exit.json`).
- PASS: повтор всех 14 тестов ExecutorTest с Docker socket, адресом
  host.docker.internal и образом Kafka 4.0.0: 14 PASS, BUILD SUCCESSFUL,
  exitCode=0, 7 минут 11 секунд (`executor-retest.log`, `executor-retest-exit.json`).
- Итог по всем 114 классам: 1122 уникальных теста, 1121 PASS, 0 FAIL, 1 SKIP.
  Результаты сведены из полного запуска и полного повтора единственного упавшего
  класса, без изменения исходных XML. Проверено совпадение имён всех 14 тестов
  до и после повтора. Сводка — `baseline-test-summary.json`, отдельные исходные
  XML повторного запуска — `upstream-retry-results/`.
  Пропущенный testUserTaskParameters уже имеет @Ignore в upstream; новые
  пропуски или исключения из набора не добавлялись.
- Первый исходный JUnit-прогон прерван остановкой Docker, без итогового отчёта;
  он не засчитывается как PASS. Полный повтор сохраняет журнал
  `docs/experiments/task2-evidence/upstream-test.log` и код завершения в `upstream-test-exit.json`.
- Baseline User-Task-ID: `c660aefe-b10e-4f64-adc7-8980d7c1b4ba`.
  POST вернул HTTP 200; план содержит 14 перемещений реплик, 35 MiB данных,
  17 перемещений лидеров. В broker config подтверждены
  `leader.replication.throttled.rate=10485760` и
  `follower.replication.throttled.rate=10485760`.
  Материалы проверки сохранены в `docs/experiments/task2-evidence/`.
  Digest базовых образов Kafka и сборочной Java сохранены в `base-images.json`.

Первый запрос до накопления валидного окна был отклонён с
NotEnoughValidWindowsException; он виден в user-tasks.json как CompletedWithError.
Успешный baseline определяется указанным выше User-Task-ID, а не этой ранней попыткой.

Это функциональная проверка, а не эксперимент по эффективности метода:
параллельно выполнялась исходная Gradle-проверка. Задержки тестового producer
и длительность этого rebalance нельзя использовать как итоговые результаты диплома.

При исходном выполнении Task 2 коммиты, git add и push не выполнялись. Исходники
были скачаны в отдельный вложенный Git-репозиторий; fork/submodule тогда не настраивался.
После тестов восстановлены окончания строк gradlew; рабочее дерево Cruise Control
чистое, HEAD остался на закреплённом коммите.
Существующий .gitignore исключает docs: документ сохранён локально и сам по себе
не появится в git diff.

## Настройка submodule после Task 3

27.10.2026 по запросу пользователя `cruise-control/` оформлен как полноценный
submodule форка `https://github.com/ArtemChepenkov/cruise-control.git`.
Добавлен корневой `.gitmodules`, выполнены `git submodule init` и
`git submodule absorbgitdirs cruise-control`. Исходники не удалялись и не менялись;
HEAD и ссылка в индексе родительского репозитория остались на
`ad687d1cddcc735636195ae1945a8e0ccb9c48d9`.

В текущей копии remote `origin` указывает на форк, официальный remote сохранён как
`upstream`. Проверено, что закреплённый коммит входит в историю `origin/main`.
`git submodule status` теперь завершается успешно.

Служебный каталог перенесён в `.git/modules/cruise-control`, а внутри
`cruise-control/.git` находится файл-ссылка. Dockerfile и его ignore-файл учитывают
этот формат: в build-контекст включаются исходники и метаданные только этого
submodule. В контейнере сборки создаётся самостоятельная копия Git-метаданных,
чтобы исходная Gradle-сборка продолжала определять версию и commit ID.
Метаданные основного репозитория и каталоги других submodule не включаются.
В финальные образы Git-метаданные не копируются.

Проверки после преобразования:

- `git submodule update --init --recursive` и `git submodule status` — успешно.
- `docker compose --progress plain -f infrastructure/docker-compose.yml build broker-1 cruise-control` — успешно, собраны оба образа.
- Из JAR финального образа прочитан `cruise-control-version.properties`:
  `commitId=ad687d1cddcc735636195ae1945a8e0ccb9c48d9`, `version=2.5.147-SNAPSHOT`.
- `docker compose -f infrastructure/docker-compose.yml config --quiet` — успешно.
- Рабочее дерево submodule чистое, ссылка в индексе основного репозитория не изменилась.

Журнал сборки: [submodule-build.log](../experiments/task2-evidence/submodule-build.log).
Версия из артефакта: [submodule-artifact-version.txt](../experiments/task2-evidence/submodule-artifact-version.txt).
Стенд при этой проверке не запускался, исходные JUnit-тесты повторно не выполнялись.

Инструкция клонирования и работы с submodule добавлена в корневой README.
Коммиты, staging и push при этой настройке не выполнялись: `.gitmodules` и
изменения Docker-сборки нужно включить в следующий пользовательский коммит.
