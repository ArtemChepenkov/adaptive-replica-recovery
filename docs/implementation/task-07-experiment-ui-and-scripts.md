# Task 7 — UI и сценарные скрипты

## Что реализовано

Runner получил три страницы: запуск опыта, наблюдение и итоговый результат.
UI и bash-скрипты обращаются к одному REST API, реализованному в Task 6.
Логика выполнения, остановки, проверки очистки и расчёта показателей остаётся в Runner.

Работа выполняется в подготовленной пользователем ветке `experiment-ui-and-scripts`.
Ветки, staging, коммиты и push не создаются. Submodule Cruise Control не изменяется.

## Страницы

- `/`: выбор YAML из `/api/profiles`, просмотр исходного сценария, изменение
  `slo.produceP99Ms`, `slo.maxErrorRate` и seed. Запуск — JSON POST на
  `/api/experiments`, затем переход к наблюдению. Полный сценарий сохраняется;
  в форме меняются только эти три поля. Ошибки API показывают поле и причину.
  Есть список запусков, ссылки на результаты и кнопка подтверждённой очистки.
- `/experiments/{id}`: опрос статуса, метрик и событий с паузой 1 секунда после
  завершения предыдущего опроса. Четыре графика: оконный p99/SLO, лимит репликации,
  оставшиеся данные и доля ошибок/предел. Состояние ограничений, последнее решение,
  предупреждения и журнал событий. Stop отправляет один POST и блокируется.
  После завершения появляется ссылка на результаты; графики остаются доступны.
- `/experiments/{id}/results`: сохранённые time-to-safe, длительность восстановления,
  критические партиция-секунды, время нарушения SLO, максимальный оконный p99
  и средняя доля ошибок. Показаны состояние, причина, очистка, полнота измерений
  и файлов, события. Незавершённый опыт перенаправляется на страницу наблюдения.

`PageController` проверяет существование опыта и допустимость ID.
Неизвестные ID дают 404, недопустимые — 400. Thymeleaf передаёт ID и режим
test-lab в атрибутах страницы; данные сценариев/событий выводятся через textContent.

Для итоговой страницы добавлен `GET /api/experiments/{id}/summary`:
он читает готовый summary.json через существующее хранилище.
Незавершённый опыт даёт 409, неизвестный — 404. Браузер не пересчитывает показатели.

## Корректность отображения и запросов

Отсутствующие показатели отображаются как «нет данных» или разрыв графика.
Нули не подставляются вместо неизвестных измерений. Максимальный оконный p99
подписан отдельно: это не общий p99 всех запросов. Неполное покрытие риска,
задержек и ресурсной диагностики видно на странице результатов.

Имитация явно обозначается TEST-LAB по профилю приложения или по сохранённому
событию `SIMULATED_TEST_LAB_NO_PHYSICAL_INFRASTRUCTURE` в истории опыта.
Это сохраняет маркировку искусственного результата и при открытии из другого профиля.

GET-запросы интерфейса ограничены timeout. Опросы не перекрываются даже при
раннем отказе одного из трёх endpoints. Неоднозначный ответ на POST (потеря связи,
5xx/408, повреждённый успешный ответ) не приводит к автоматическому повтору запуска.
Форма предлагает проверить список опытов. При возврате через BFCache страница
перезагружается, чтобы восстановить графики/опрос и не сохранить отключённую форму.

Числа вне точного целочисленного диапазона JavaScript отклоняются в UI:
для таких сценариев сохраняется возможность запуска через CLI без округления Java long.

## Файлы

В `experiment-platform/experiment-runner/src/main/` добавлены:

- `java/ru/nsu/replicarecovery/runner/web/PageController.java`;
- `resources/templates/index.html`, `active.html`, `results.html`;
- `resources/static/js/ui.js`, `start-experiment.js`, `active-experiment.js`, `results-experiment.js`;
- `resources/static/css/app.css`;
- `resources/static/vendor/`: Chart.js 4.5.1, js-yaml 4.1.1, лицензии и sources.json
  с адресами загрузки и SHA-256. Библиотеки входят в JAR, runtime CDN не требуется.

Добавлены MVC-тесты `PageControllerTest`, проверки нового endpoint в
`ExperimentApiControllerTest` и проверки summary в `ExperimentCoordinatorTest`.
Поведение браузерной логики проверяет `infrastructure/tests/ui-behaviour.cjs`.

## CLI

Из корня проекта в WSL:

```bash
bash infrastructure/scripts/run-experiment.sh infrastructure/scenarios/runner-smoke.yaml
bash infrastructure/scripts/stop-experiment.sh <experiment-id>
bash infrastructure/scripts/reset-lab.sh
```

`RUNNER_API_URL` задаёт адрес Runner (по умолчанию http://localhost:8080).
Run принимает читаемый YAML/JSON-файл, Stop — проверяемый ID, Reset не принимает
аргументов. Скрипты не содержат lifecycle-логики: отправляют соответствующий POST,
сохраняют ProblemDetail в stdout, ошибки curl — в stderr и возвращают ненулевой
код при неуспешном HTTP. Используются конечные connect/total timeout без повторов POST.

Проверочный `infrastructure/tests/api-scripts-smoke.sh` перед изменяющими запросами
проверяет маркер test-lab домашней страницы и отсутствие работающего чужого опыта.
Он проверяет валидацию, конфликты, COMPLETED, пять файлов, равенство API summary
и файла, ранний CANCELLED, повторную остановку и reset. С `UI_EXPERIMENT_ID`
сравнивает `.spec` UI и CLI за исключением seed и проверяет, что seed различается.
Дополнительно сравниваются полные experiment.json после исключения ID, временных
меток жизненного цикла и `.spec.seed`; остальные поля обязаны совпасть.

## Запуск и проверки

Из `experiment-platform`:

```bash
bash ./gradlew :experiment-runner:bootRun --args='--spring.profiles.active=test-lab'
```

Открыть http://localhost:8080. Для полного набора тестов:

```bash
bash ./gradlew test :experiment-runner:bootJar --no-daemon --console=plain
```

Из корня проекта (для JS-тестов — Node.js 20+, в этой среде использован Windows Node):

```bash
node --test infrastructure/tests/ui-behaviour.cjs
bash infrastructure/tests/api-scripts-smoke.sh <fresh-evidence-directory> <runner-results-root>
```

Результаты фактических прогонов сохраняются в `docs/experiments/task7-evidence/`.
Первый прогон PageControllerTest подтвердил 5 ожидаемых ошибок отсутствующих страниц.
Затем проверки реального рендеринга Thymeleaf, API и координатора прошли.
Общий прогон завершился BUILD SUCCESSFUL за 1 минуту 18 секунд: 178 Java-тестов
(123 Runner, 46 Load Generator, 9 common-model), failures/errors/skipped — 0.
Runner протестирован заново; неизменённые Load Generator/common-model — UP-TO-DATE
после предыдущих успешных прогонов. 6 JS-тестов прошли на Windows Node.js 24.22.1;
синтаксис JS и bash проверен. Старый Node в WSL не поддерживает `node --test`,
поэтому JS-проверки выполнялись из Windows.

В реальном in-app браузере проверены:

- выбор runner-smoke.yaml, seed 20261031, запуск и COMPLETED;
- четыре отрисованных графика, карточки результата и предупреждение о неполном покрытии риска;
- возврат кнопкой браузера «Назад» к работающим графикам;
- ошибочный временный YAML: UI показывает `schemaVersion` и причину серверной валидации;
- остановка во время прогрева: CANCELLED без faultAt/recoveryStartedAt;
- подтверждение очистки стенда кнопкой UI.

UI-опыт COMPLETED: `8e2fa225-1459-467c-9691-9e9685f93838`.
UI-опыт CANCELLED: `fbeed407-6ee6-487d-bab9-559cb9e5d7bc`.
Временные сценарии для проверки ошибки и ранней остановки удалены из каталога
сценариев после проверки; их копии остались только в каталоге доказательств.

`cli-smoke-final.log` содержит PASS для UI/CLI comparison и полного CLI smoke.
Файлы `ui-cli-spec.diff` и `ui-cli-record.diff` пустые: конфигурации и
остальные поля experiment.json совпали, seed различается (20261031 и 20260910).
Проверены 400/409, ранний CANCELLED, повторный Stop, reset, ровно пять файлов
и полное равенство summary API содержимому summary.json.

Сводка, SHA-256 JAR, JUnit XML и список suites — `test-summary.json` и `junit/`.
Снимки страниц — `ui-start.png`, `ui-active.png`, `ui-results.png`,
`ui-validation.png`, `ui-cancelled.png`, `ui-reset.png`; превью — `ui-preview.png`.
`browser-checks.json` фиксирует UI-проверки, `browser-console.json` не содержит ошибок JS.

### Особенности этой среды

Сборка и CLI проверялись с Java 17 в WSL. Из Windows-браузера localhost WSL
в этой сессии недоступен, поэтому для UI тот же собранный JAR последовательно
запускался непосредственно в Windows с установленной Java 22.0.2.
Для Windows Java потребовался ASCII-каталог временных Unix-сокетов:
`-Djdk.net.unixdomain.tmpdir=C:/diplom/docs/experiments/task7-evidence/java-tmp`.
Без него JDK падал внутри PipeImpl с `Unable to establish loopback connection`.
Это параметр проверочного процесса; сетевые настройки и исходники приложения
не менялись. Все HTTP-серверы оставались привязаны к 127.0.0.1.
Windows и WSL Runner работали последовательно с одним каталогом результатов;
одновременно два координатора не запускались.
После проверок оба тестовых Runner штатно остановлены; для WSL в
`runner-cli.log` подтверждён graceful shutdown.

Если в этой среде снова потребуется открыть UI через Windows Java, из
`C:/diplom/experiment-platform` в PowerShell можно запустить:

```powershell
New-Item -ItemType Directory -Force C:/diplom/tmp/runner-java | Out-Null
java '-Djdk.net.unixdomain.tmpdir=C:/diplom/tmp/runner-java' -jar experiment-runner/build/libs/experiment-runner-0.1.0-SNAPSHOT.jar --spring.profiles.active=test-lab
```

Затем открыть http://localhost:8080; остановка приложения — Ctrl+C.

## Границы задачи и уточнение плана

В шаге 6 указан `smoke-fixed.yaml`, но такого файла в текущем проекте нет.
Для сравнения UI/CLI используется существующий `runner-smoke.yaml` с
`resources.profile: test-lab-only`. Это проверка одинаковой конфигурации и
оркестрации, а не эффективности восстановления Kafka.
Реальный DockerLabController — Task 9, контроллер Cruise Control — Tasks 12–13.
В Task 7 физический стенд не запускается и реальные отказы не вносятся.

Документация и доказательства остаются локальными: `docs/` исключён текущим .gitignore.
