# Task 9 — ресурсные профили, отказы и калибровка

Реализован физический адаптер стенда для Runner: проверка возможностей,
применение YAML-профилей, расписание изменений, управляемые отказы и проверяемая
очистка. Настроенный предел и подтверждённый измерением профиль разделены.
Работа выполняется в подготовленной ветке `lab-profiles-and-faults`; ветки,
staging, коммиты и push не создавались. Submodule Cruise Control не менялся.

## Java-адаптер

В `experiment-platform/experiment-runner/src/main/java/ru/nsu/replicarecovery/runner/lab/`:

| Компонент | Назначение |
|---|---|
| CommandRunner | Фиксированные скрипты/enum/argv без shell-команд из API, проверка аргументов, deadline, bounded stdout/stderr и JSON |
| DockerLabController | Валидация всех исходных/запланированных профилей и fault до прогрева, подготовка, привязка событий к опыту |
| ResourceProfileApplier | Проверка возможностей/admission, применение, события с наблюдаемыми tc/CPU/io результатами |
| ResourceProfileScheduler | Заранее заданные изменения по монотонным часам, ровно одно применение, отмена без фонового mutator thread |
| FaultActionExecutor | Проверка action/target, before/after события, требование наблюдаемого результата |
| LabCleanupService | Все фазы очистки с агрегацией ошибок, даже при отказе первого шага |

LabController дополнен beginExperiment/loadStarted/tick с default no-op для старых
имитаций. Координатор пишет события lab в events.log. Прогрев отсчитывается сразу
после принятого запуска нагрузки: долгий профиль с offset=0 не продлевает fault.at.
После tick повторно проверяются stop/timeout, чтобы не начать recovery после дедлайна.
Время отказа берётся из подтверждённого физического наблюдения скрипта;
RESTART фиксирует остановку до повторного старта. Время завершения recovery
сохраняется сразу при получении завершённого статуса, до долгих операций
с профилями/мониторингом. Для этих границ добавлены регрессионные тесты.

Обычный профиль использует реальный DockerLabController; test-lab остаётся имитацией.
Реальные операции требуют запуска Runner в Linux/WSL. Таймаут команды и cleanup
по умолчанию 3 минуты, поскольку старт/health Kafka требует больше прежних 30 секунд.

## Скрипты, профили и отказы

`apply-profile.sh`, `inject-fault.sh` и `cleanup-lab.sh` вызывают общий
`lab-resources.py`. Он работает только с проверенными контейнерами Compose-проекта
по service labels. LAB_BROKER_IDS задаёт физическую топологию 4/6 брокеров;
старые неактивные final-контейнеры не включаются в dev автоматически.
Незавершённые собственные операции учитываются по сохранённому точному container ID.

В `infrastructure/profiles/` находятся normal, network-constrained, disk-constrained,
high-latency, burst-load, broker-failure, zone-degradation, combined-degradation
и дополнительный packet-loss для отдельной семантики ADD_PACKET_LOSS.
Параметры YAML: schemaVersion/name, brokers, cpu.cpus, network
egressMbit/ingressMbit/delayMs/jitterMs/lossPercent, disk readMiBps/writeMiBps.
`null` означает отсутствие конечного ограничения. Неизвестные поля/плохие диапазоны
и неподходящие targets отклоняются. Цели и значения можно изменить и перекалибровать.

Ограниченные network/disk/high-latency/combined профили первоначально направлены
на broker-4 как отдельный bottleneck. normal восстанавливает базовые ресурсы;
burst-load и broker-failure — аппаратный baseline, а всплеск/отказ задаётся
LoadSpec/FaultSpec. Никаких скрытых изменений генератора ресурсный профиль не делает.

Сеть меняется внутри namespace брокера на всех его eth-интерфейсах. Egress —
HTB/netem, ingress — redirect в собственный IFB с HTB. Policing был отклонён
из-за фактически слишком низкой полосы; исправление проверено новым полным замером.
Принадлежность root/ingress/IFB проверяется; чужие правила не удаляются.
CPU ограничивается Docker с проверкой HostConfig. Конечный дисковый предел
применяется через io.max только в собственном private cgroup при доступной записи,
с подтверждением прочитанных значений для устройства Kafka volume.

Поддержаны STOP/KILL/RESTART_BROKER, ISOLATE_BROKER/DOMAIN, LIMIT_NETWORK,
ADD_LATENCY, ADD_PACKET_LOSS, LIMIT_DISK. Изоляция проверяется соединением из другого
брокера: localhost healthcheck не доказывает сетевую недоступность извне.

## Очистка

Координатор сначала останавливает генератор и recovery; физические фазы:
сброс собственных tc/CPU/io → запуск брокеров → health → отсутствие reassignments
и повторная проверка ресурсов. Фазы выполняются независимо с агрегацией ошибок.
Журнал исходных ресурсов хранится в results/lab-state и очищается только после
подтверждённого восстановления. Повторная очистка должна вернуть success.

Остановленный собственным fault брокер может получить normal с отложенной
проверкой namespace/cgroup после рестарта. Это позволяет расписанию вернуться
к normal во время запланированного отказа. Неопределённая очистка блокирует новый опыт.

## Калибровка и допуск

[Протокол калибровки](../experiments/calibration-protocol.md) содержит команды и допуски.
Admission привязан к SHA-256 профиля, Docker/boot identity, точным container IDs
и block device. Он публикуется только после подтверждённой очистки; после изменения
конфигурации/среды его нужно получить заново.

- iperf3: по 60 секунд в каждом направлении, принимаемые mean/p95, допуск полосы ±10%.
  RTT измеряется отдельно до/после, допуск добавленной задержки ±20%.
- fio: sequential/random read/write × 4 КиБ/1 МиБ, по 60 секунд direct I/O в cgroup
  брокера. Используется эксклюзивно создаваемый regular UUID-файл в Kafka volume,
  не сегмент и не дополнительный каталог в log.dirs. Удаляется только собственный файл.
  Remote fio/iperf процессы ограничены timeout и собственным PID guard.
- Host: физические параметры Windows и виртуальные параметры WSL фиксируются
  отдельно, вместе с версиями стека/фоновой нагрузкой; неизвестные поля помечаются.
- Kafka: один Load Generator JAR/seed/workload без recovery запускается в WSL и
  контейнере. Из raw CSV после прогрева вычисляются empirical p99 и throughput.
  Это сравнение размещения клиента, не изолированная стоимость виртуализации:
  сетевой маршрут, cgroup/OS и последовательный порядок остаются смешанными факторами.

## Проверки и ограничения

Java-тесты проверяют whitelist (включая symlink родительского каталога), deadline,
расписание normal→network→normal, отмену, ровно одно применение, исчерпывающую
очистку и валидацию до подготовки. Регрессионные тесты координатора проверяют
долгий tick, начало прогрева и физические временные отметки.
Финальный обычный прогон: 210 тестов PASS, один opt-in physical test SKIPPED,
BUILD SUCCESSFUL за 2 минуты 37 секунд. Затем physical test отдельно PASS
за 1 минуту 24 секунды: 211 различных Java-тестов успешно проверены.
JUnit XML сохранены в `docs/experiments/task9-evidence/junit-unit/` и
`junit-physical/`; журналы — `final-verification-2.log`, `java-physical.log`.

Физический Java-тест вызывает настоящий CommandRunner/DockerLabController:
validate → prepare normal → расписание network-constrained → STOP broker-4 →
normal при собственном остановленном broker → две успешные очистки.
Его часы расписания управляются тестом для порядка операций, а команды физические.
Он не запускает нагрузку/recovery и не измеряет эффективность метода или SLO.
Спецификация, события и результат — `java-physical/`.

Калибровка network-constrained: target 100 Мбит/с, egress 95,604 и ingress
95,595 Мбит/с, оба отклонения около 4,4% в допуске ±10%. Для baseline fio
выполнены все восемь 60-секундных режимов. Kafka baseline на одном JAR после
10 секунд прогрева: WSL 97,94 сообщений/с, p99 89,776 мс; контейнер
95,47 сообщений/с, p99 56,073 мс; ошибок в обоих измеряемых окнах нет.
Это одна последовательная пара размещений, не причинная оценка виртуализации.
После всех отказов повторены network normal и все восемь fio normal:
оба набора PASS. Сетевая полоса вернулась к 27,6/29,5 Гбит/с без остаточного
ограничения. Диск показал разброс −6,6…+36,1% относительно исходного baseline,
что явно сохранено в протоколе; стабильность промышленного диска не заявляется.
Финальный host snapshot complete=true содержит физические Windows CPU/RAM/накопитель,
виртуальные ресурсы WSL, версии стека и фон. `final-restored-state.json`
подтверждает отсутствие временных файлов/benchmark PID/собственных qdisc и IFB,
исходные CPU/io, здоровые брокеры и пустой журнал изменений.
Общая сводка — `docs/experiments/task9-evidence/checkpoint-summary.json`.
После проверки дипломные контейнеры остановлены без удаления контейнеров/томов;
посторонний `postgres_db` оставлен работающим. Подтверждения — `lab-stop.log`,
`project-after-stop.json`, `running-containers-after-stop.txt`.

24 Python-теста (15 resource + 9 calibration) прошли. Они покрывают proof/cleanup,
неподтверждённые jitter/loss, топологию, чужие tc, stopped targets, io.max,
принадлежность bootstrap/CC и отказ без изменения ресурсов при busy preflight.
Синтаксис Bash/Python и Compose dev/final проверен.

Все 9 профилей дважды применены (либо дважды получили ожидаемый unsupported)
и дважды очищены: `resource-smoke/cases.json`. Первый переход к fault обнаружил
неподходящий для Docker 27 флаг `docker stop --timeout`; он заменён на `--time`.
Неудачная попытка сохранена, её exit cleanup успешен. Новый `fault-smoke/`
подтверждает STOP/KILL/RESTART, ISOLATE_BROKER/DOMAIN, LIMIT_NETWORK и две очистки
после каждого. ADD_LATENCY/ADD_PACKET_LOSS/LIMIT_DISK отклонены до применения
по отсутствию калибровки либо доступной дисковой возможности.

В Docker Desktop io.max брокера смонтирован read-only. Engine update не применил
дисковую полосу; наличие io controller не подтверждает предел. SYS_ADMIN/host mounts
не включались. Конечные дисковые профили здесь получают unsupported до прогрева
и не допускаются к итоговой серии. Базовый fio измеряет виртуализированный volume,
а не промышленный диск.

Jitter/loss устанавливаются через netem, но их распределение/вероятность требуют
отдельной статистической проверки: калибровка не выдаёт admission по одному RTT/throughput.
Полный контур нового адаптивного восстановления требует Tasks 12–13. Task 9
проверяет инфраструктуру и параметры стенда, а не эффективность метода.

## Как повторить проверки

Обычные тесты не выполняют физические отказы:

```bash
# Из experiment-platform в WSL
bash ./gradlew test :experiment-runner:bootJar :load-generator:bootJar --no-daemon --console=plain
# Из корня проекта
python3 infrastructure/tests/test_lab_resources.py
python3 infrastructure/tests/calibration-test.py
```

Для физических проверок нужен поднятый свободный dev-стенд и успешная сетевая
калибровка по протоколу. Используйте новые каталоги доказательств:

```bash
# Из корня проекта
bash infrastructure/tests/resource-profile-smoke.sh all results/task9-new-profile-check --faults
# Из experiment-platform; LAB_PROJECT_ROOT указывает на корень текущего проекта
RUN_LAB_INTEGRATION=true LAB_PROJECT_ROOT=/mnt/c/diplom \
  LAB_INTEGRATION_EVIDENCE_DIRECTORY=results/task9-new-java-check \
  bash ./gradlew :experiment-runner:test \
  --tests ru.nsu.replicarecovery.runner.lab.DockerLabControllerIntegrationTest --no-daemon --console=plain
```
