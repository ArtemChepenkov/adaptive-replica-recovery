# V2 Task 1 — контракты и конфигурация

Дата: 29 ноября 2026 года.

План: [Task 1 новой версии](C:/diplom/docs/superpowers/plans/2026-11-28-coordinated-recovery-control.md).
Спецификация: [согласованное управление](C:/diplom/docs/superpowers/specs/2026-11-28-coordinated-recovery-control-design.md).

## Что реализовано

Добавлен `RecoveryControlSpec`: явный режим управления и шесть групп настроек — throttle, concurrency, observation, reaction, progress и mode. Скорость хранится в байтах в секунду, конкурентность — в количестве задач перемещения. Есть пять режимов: COORDINATED, COORDINATED_RATE_ONLY, FIXED, STOCK, LEGACY_AIMD.

Начальный профиль соответствует спецификации: R от1 до4МиБ/с, старт1; C от1 до6, старт2; быстрый период2с, epoch2с, окно15с, возраст метрик6с; beta0,7, запас0,85, EWMA4/20с. Это параметры пилота, а не доказанный оптимум.

Для LEGACY_AIMD сохранён отдельный исходный профиль: интервал10с, окно60с, cooldown20с, шаг5МиБ/с и предел изменения20МиБ/с. Эти значения присутствуют и в нормализованном control, и в совместимом представлении; явно заданные параметры не игнорируются. Начальные настройки нового метода не подменяют legacy-профиль.

Добавлен `MeasurementSpec`: общий горизонт, ограниченное ожидание поздних ответов, привязка фаз и контроль без восстановления. Начальные значения:15минут,30секунд, RECOVERY_STARTED, noRecoveryControl=false.

`ExperimentSpec` и `RecoverySpec` расширены nullable-полями новой версии; прежние Java-конструкторы сохранены. Валидатор и YAML-загрузчик различают schemaVersion1 и2. Для V2 обязательны все группы управления и measurement; разрешённые отсутствующие значения внутри группы заполняются defaults. RATE_ONLY фиксирует min=initial=max по C.

Валидация отклоняет отрицательные и противоречащие границы, C выше объявленного предела, нецелые числовые поля, бесконечные значения, неверные периоды, EWMAshort>=long и недостаточное удержание epochs для окна. Противоречивые legacy/new-поля не получают молчаливый приоритет. Совпадающие legacy-значения и полностью нормализованный JSON читаются повторно.

Schema1 сохраняет прежние defaults, включая60-секундное окно и10-секундный интервал. Старые сохранённые JSON без новых полей читаются: хранилище добавляет null только отсутствующим расширениям schema1, не ослабляя строгую проверку остальных полей.

## Граница готовности

Новый алгоритм пока не подключён. Runner явно отказывает в исполнении schema2 до создания опыта и воздействий на стенд. Это предотвращает незаметное исполнение COORDINATED старым FIXED/AIMD-клиентом. Временный запрет нужно убрать в Task11 после готовности протокола и жизненного цикла общегоH.

Legacy-поля в нормализованном RecoverySpec — совместимое представление старого record. Источник истины V2 — `recovery.control`, включая точные bytes/s; округлённые MiB-поля не используются для будущих новых решений.

## Проверка

До реализации зафиксирован RED отсутствующих контрактов; затем RED нового загрузчика и чтения исторических результатов. Дополнительные regression-тесты выявили и исправили сравнение LongNode/IntNode и legacy-порог прогресса вне явно заданного диапазона.

Полный запуск моделей и Runner завершился BUILD SUCCESSFUL:

```bash
cd /mnt/c/diplom/experiment-platform
JAVA_HOME=/home/artem/.gradle/jdks/eclipse_adoptium-17-amd64-linux.2 ./gradlew \
  :common-model:test :experiment-runner:test --offline --no-daemon --max-workers=2 --console=plain
```

Среда проверки: WSL Ubuntu и уже установленная Java17. Физическая Docker-проверка Runner требует RUN_LAB_INTEGRATION=true и в этом запуске не включалась. Длительные эксперименты не запускались.

Основные новые проверки: настройки пилота; bounds/finite/durations; все пять режимов; фиксированный C; null/unknown-поля и несовместимые группы; повторное чтение нормализованного JSON; совместимость старого результата; запрет неподключённого исполнения V2.

## Минимальный пример V2

Полный нормализованный JSON всех полей: [v2-normalized-contracts.json](C:/diplom/docs/implementation/examples/v2-normalized-contracts.json). Его идентичная копия находится в test resources и проверяется отдельным round-trip тестом загрузчика.

Пример предназначен для чтения и валидации, до интеграции исполнение отклоняется.

```yaml
schemaVersion: 2
name: coordinated-pilot
timeout: 30m
slo:
  produceP99Ms: 2500
  maxErrorRate: 0.03
load:
  mode: CONSTANT
  messageSizeBytes: 1024
  schedule:
    - duration: 20m
      requestsPerSecond: 100
recovery:
  riskOrderingEnabled: false
  control:
    mode: COORDINATED
    throttle: {}
    concurrency: {}
    observation: {}
    reaction: {}
    progress: {}
  execution:
    maxClusterMovements: 6
measurement: {}
resources:
  profile: normal
fault:
  action: STOP_BROKER
  target: broker-6
  at: 2m
```

Ветка основного репозитория: coordinated-recovery-v2. Коммиты, staging и push не выполнялись.


## Итог общей проверки

BUILD SUCCESSFUL; все14Gradle-задач выполнены заново. common-model: 35 тестов, failures=0, errors=0, skipped=0; load-generator: 80 тестов, failures=0, errors=0, skipped=0; experiment-runner: 212 тестов, failures=0, errors=0, skipped=1 . Единственный пропуск — физический Docker-тест, включаемый отдельно. Журнал: [gradle-test.log](C:/diplom/results/coordinated-v2/implementation-2026-11-29/gradle-test.log); [сводка и hashes исходников](C:/diplom/results/coordinated-v2/implementation-2026-11-29/test-summary.json).
