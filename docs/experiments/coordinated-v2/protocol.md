# Протокол наблюдений и статуса восстановления V2

Дата: 29 ноября 2026 года. Основание: [спецификация V2](C:/diplom/docs/superpowers/specs/2026-11-28-coordinated-recovery-control-design.md), Task 2 [плана реализации](C:/diplom/docs/superpowers/plans/2026-11-28-coordinated-recovery-control.md).

Документ определяет wire-контракт. HTTP V2, регулятор и новые опыты относятся к следующим задачам. Старый `/api/load/metrics/current` и DTO `LoadMetricsSnapshot` сохраняются.

## Наблюдение ObservationSnapshotV2

| Поле | Значение и единицы |
| --- | --- |
| schemaVersion | Ровно 2 |
| loadSessionId | Непустой идентификатор запуска нагрузки |
| sourceInstanceId | Идентификатор экземпляра источника; меняется после его перезапуска |
| snapshotSequence | Неотрицательный номер source snapshot, а не HTTP GET |
| generatedAt | UTC Instant для сопоставления журналов |
| sourceElapsedNanos | Неотрицательное время от начала сессии по монотонным часам источника, нс |
| controlHash | SHA-256 нормализованного `{slo,control}`, 64 строчных hex-символа |
| controlSettings | Полный снимок SLO и recovery, включая новый recovery.control |
| slo | Агрегат завершений в последнем rolling SLO-окне |
| epochs | Упорядоченный хвост закрытых неперекрывающихся коротких интервалов |
| rates | Кумулятивные счётчики и интенсивности с разными числителями |
| pending | Количество ожидающих запросов и возраст старейшего от планового момента |
| barrier | Отметка источника после применения действия; null до первой отметки |
| postBarrierSlo | Агрегат rolling окна для запросов с planned start строго после barrier; null до barrier |
| postBarrierEpochs | Короткие интервалы cohort; пустой список до barrier |
| producerDiagnostics | Доступные показатели производителя; отсутствие не заменяется нулём |
| qualityFlags | Недостаток наблюдений или текущая неполнота данных; не замена ошибкам/latency |

DTO делает защитные копии списков/карт. Обязательные поля, неотрицательные счётчики, конечность чисел и границы времени проверяются в конструкторе. Отсутствующие producer diagnostics нормализуются в пустую карту, что означает «нет данных».

Для Task4 источник использует ограниченный буфер завершений: `load.v2.max-observations`, начальное значение65536, фактическая величина сохраняется в source.json. Переполнение помечается OBSERVATION_BUFFER_OVERFLOW, пока отброшенные завершения пересекаются с текущим rolling окном. Это не разрешает признать усечённую выборку благополучной. Обычное вытеснение устаревших epochs/barriers не является ошибкой и не оставляет вечного запрета роста. INSUFFICIENT_OBSERVATIONS обозначает недостаток успешных завершений для p99; свежесть heartbeat и достаточность различаются.

Номинальный epoch2с закрывается по фактическому монотонному времени источника. В wire сохраняются реальные start/end: задержавшийся sampler не создаёт задним числом наблюдений ожидания. Длительный пропуск отмечается EPOCH_HISTORY_GAP; обычный небольшой scheduler jitter не считается потерей метрик. Поздние callbacks сохраняются в глобальном rolling окне; существенно опоздавшая обработка получает временный флаг LATE_OBSERVATIONS.

Повторное чтение JSON не делает его новым наблюдением. Потребитель сравнивает session/source/sequence и ведёт локальное время получения/продвижения sequence. Он не вычисляет возраст вычитанием собственных nanoTime и sourceElapsedNanos. Смена сессии, экземпляра или регресс sequence требует переинициализации управляющих выводов; эта логика относится к provider следующей задачи.

## Агрегаты, epochs и интенсивности

`Aggregates` содержит completed, successful, errors, p50Ms/p95Ms/p99Ms, meanSuccessfulMs и errorsByType. Выполняется `successful+errors=completed`. Процентили и среднее рассчитаны только по успешным завершениям. При отсутствии успехов все четыре значения null. Если значение недоступно при положительном числе успехов, null сохраняется. Достаточность выборки определяется политикой отдельно.

Доля ошибок выводится как `errors/completed` только при completed>0. Пустое окно не означает нулевую задержку или нулевую долю ошибок. ErrorsByType содержит доступную детализацию, её сумма не превышает errors. Отсутствие детализации не устраняет сами ошибки.

`Epoch(sequence,startElapsedNanos,endElapsedNanos,aggregates,newlyOverdue)` задаёт `[start,end)`, start>=0, end>start. Sequence возрастают, интервалы не перекрываются и заканчиваются не позднее sourceElapsedNanos. Смежные интервалы могут иметь общую границу. Пропуск видим как разрыв, а не благополучный epoch. NewlyOverdue — число новых пересечений целевого времени ожидания внутри epoch, не число всех когда-либо медленных запросов.

Rolling окно и сумма сохранённых epochs не обязаны совпадать: границы и глубина хранения различаются. Cohort является подмножеством глобального rolling окна; её completed/successful/errors не превышают соответствующие глобальные значения. Глобальный SLO не очищается после barrier.

`Rates` содержит кумулятивные planned/actuallySubmitted/completed/successful. Planned — запросы, уже положенные по расписанию, даже если поток отправки отстал. ActuallySubmitted — попытки фактического send, включая синхронный отказ. Сохраняется `planned>=actuallySubmitted>=completed>=successful`. OfferedRps/submittedRps/completedRps/successfulRps — конечные неотрицательные интенсивности на объявленном источником интервале, с отдельными числителями. Это не четыре имени одной пропускной способности.

Pending(count,oldestAgeNanos) не требует callback. При count=0 oldestAgeNanos=null, при count>0 — известный неотрицательный возраст старейшего от planned start. Неуспешное подтверждение не доказывает потерю сообщения.

## Barrier

`ObservationBarrier(loadSessionId,sourceInstanceId,actionGeneration,plannedAfterElapsedNanos,capturedAt)` использует часы источника. Generation/elapsed неотрицательны, source/session совпадают со snapshot, отметка не находится после sourceElapsedNanos. UTC capturedAt не вычитается из монотонного времени другого процесса.

Запрос входит в cohort только при **плановом** начале строго позже plannedAfterElapsedNanos. Поздняя отправка ранее запланированного запроса не делает его новым. Barrier фиксируется после подтверждения применения настройки; без подтверждения нельзя приписывать старым наблюдениям новое поколение.

Источник предоставляет POST `/api/load/v2/barriers` с loadSessionId/sourceInstanceId/actionGeneration. Повтор текущего generation идемпотентен; чужая сессия и регресс generation — конфликт. Генератор хранит текущий barrier и ограниченный хвост, полный журнал пишет на диск.

## Статус ControlStatusV2

Поля: schemaVersion=2, executionId, phase, admissionState, requested, applied, activeMovements, pendingMovements, lastAction, progress, qualityFlags, warnings, observationBarrier. Applied=null означает отсутствие единого подтверждённого профиля. Requested не выдаётся за applied. ObservationBarrier хранится независимо от lastAction: пока новое действие ещё не подтверждено, status продолжает показывать отметку предыдущего подтверждённого поколения. Сохраняется перегрузка12-аргументного конструктора из плана, которая берёт barrier из lastAction, если отдельная отметка не передана.

`Limits(rateBytesPerSecond,concurrency)` — положительные байты/с на участвующий брокер и положительное число межброкерных задач. Это не сумма трафика кластера и не num.replica.fetchers.

Phase: OBSERVING/STARTUP/TRACKING/BACKING_OFF/EVALUATING_ACTION/CONSTRAINT_CONFLICT/METRICS_STALE/CONTROL_ERROR/STOPPING/STOPPED. Отдельный AdmissionState: WITHIN_LIMIT/DRAINING_TO_LIMIT. Второе означает A>C и естественное завершение уже активных задач; оно совместимо с BACKING_OFF.

`Progress(remainingBytes,netBytesPerSecond,measured,sampledElapsedNanos,taskGroupId)` сохраняет unknown как null и признак измеренности. NetBytesPerSecond — чистое уменьшение остатка, может быть отрицательным при растущем отставании. Это не сетевой трафик. SampledElapsedNanos относится к часам координатора; taskGroupId определяет совместимость проб. Возраст/источник/измеренность прогресса добавляются на стороне координатора: генератор нагрузки не выдаёт собственные счётчики запросов за прогресс копирования Kafka. Источник клиентского качества и независимые sampler-данные соединяются в status, их часы не вычитаются напрямую.

Action содержит executionId, decisionNumber, actionGeneration, coordinate, before, target, reason, status, decidedElapsedNanos, applyStartedElapsedNanos, confirmedElapsedNanos, barrier, brokerStatuses. Before может отсутствовать для первого профиля. Coordinate: NONE/RATE/CONCURRENCY/FALLBACK/STOP. Status: REQUESTED/APPLYING/CONFIRMED/PARTIAL/FAILED/SUPERSEDED. Apply/confirm отсутствуют до события; ноль не означает «ещё не случилось». CONFIRMED требует apply/confirm, порядок внутри одного процесса не убывает.

Частичный успех сохраняется по брокерам. При PARTIAL RATE/FALLBACK глобальный applied=null. Подтверждение API не является измеренным изменением потока. Effect определяется отдельными наблюдениями последующих задач.

## Canonical controlHash и общий fixture

Хэшируется только нормализованный документ `{"control":recovery.control,"slo":slo}`. Ключи объектов рекурсивно сортируются лексикографически; массивы сохраняют порядок. UTF-8 без BOM, без пробелов и trailing newline. Duration — ISO-8601; float-поля — конечные JSON numbers с согласованным представлением (например, 2.0 и 2500.0), integer-поля — целые. GeneratedAt, session и legacy-адаптер recovery в digest не входят. Это канонизация нашего протокола, не заявление о реализации RFC JCS.

Эталоны:

- [protocol.json](C:/diplom/experiment-platform/common-model/src/test/resources/coordinated-v2/protocol.json): два epochs, 100 завершений/97 успехов/3 ошибки, generation7.
- [control-canonical.json](C:/diplom/experiment-platform/common-model/src/test/resources/coordinated-v2/control-canonical.json): точные байты хэшируемого документа без trailing newline.
- [control-canonical.sha256](C:/diplom/experiment-platform/common-model/src/test/resources/coordinated-v2/control-canonical.sha256): `9f07b50e6b5defd5e886e72e11927391979b6b33ad4e882f1643c7eebccdd586`.

Независимый расчёт Python: `json.dumps(document,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode('utf-8')`, затем hashlib.sha256. Java-тест сериализует DTO и сверяет точные canonical bytes и digest. Это позволяет обнаружить расхождение Python/Runner/Cruise Control. Источник вычисляет controlHash в Task4; проверка ожидаемых payload/hash перед запуском Cruise Control относится к Task10. DTO проверяет формат hash.

Потребитель проверяет payload и ожидаемый hash сессии до старта операции, а не доверяет строке controlHash. Полная конфигурация опыта имеет отдельный hash. Неизменность settings execution, возраст snapshots, решения и фактическое применение проверяются последующими задачами; JSON round-trip сам по себе их не доказывает.


## Уточнение источника Task4

RPS рассчитываются по последнему закрытому epoch. Публикация новой barrier между epochs не обнуляет их. До первого пригодного интервала выставляется RATE_INTERVAL_UNAVAILABLE. Cumulative counters при этом содержат актуальные значения.

Epochs используют полуоткрытые границы [start,end). Глобальное rolling окно и cohort после barrier сохраняют независимую completed-window семантику. Локальный UNKNOWN после drain не является фактическим callback completion и не добавляется к errors окна.

QualityFlags включают недостаток выборки/прогрев, потерю актуальных записей и пробелы наблюдений. Отсутствие producerDiagnostics означает unknown, а не нулевой throttle.

## Независимые диагностические ресурсы Task5

Необязательный ресурсный endpoint Runner передаёт отдельный снимок следующего вида. Его реализация в Runner относится к Task10; данный контракт уже принимает Cruise Control.

```json
{
  "schemaVersion": 2,
  "loadSessionId": "active-session",
  "sourceInstanceId": "runner-instance",
  "sequence": 1,
  "sampledAt": "2026-11-29T00:00:01Z",
  "complete": true,
  "samples": [
    {
      "brokerId": 1,
      "kind": "CPU",
      "usage": 0.95,
      "capacity": 1.0,
      "capacitySource": "CPU_QUOTA",
      "capacityVerified": true,
      "measured": true
    }
  ]
}
```

Все показанные поля обязательны; usage, capacity и capacitySource допускают явный null. SchemaVersion равен2, sequence и brokerId — неотрицательные целые; brokerId помещается в Java int. SampledAt — ISO Instant, complete/capacityVerified/measured — boolean. Пары brokerId/kind уникальны. Kind принимает CPU, NETWORK или DISK. Usage/capacity при наличии конечны и неотрицательны.

Для CPU usage и capacity измеряются в ядрах, capacitySource равен CPU_QUOTA и обозначает подтверждённую процессорную квоту контейнера. Для NETWORK и DISK обе величины измеряются в байтах/с, а capacitySource имеет вид CALIBRATION:NETWORK:<id> или CALIBRATION:DISK:<id> соответственно. Идентификатор калибровки непустой. Процент CPU всего компьютера или калибровка другого ресурса не считаются пригодным знаменателем.

Cruise Control вычисляет utilizationRatio=usage/capacity только при measured=true, capacityVerified=true, положительной capacity и подходящем capacitySource. Неизвестная ёмкость или недоступное измерение сохраняются как null, а не ноль. Complete требует подтверждённого полного покрытия источника и известных отношений во всех непустых samples; частичные пригодные измерения при этом сохраняются.

Чтение выполняется независимо от клиентского SLO и прогресса Kafka. При отсутствии endpoint транспорт и фоновые задачи не создаются: результат пустой, complete=false, причина NOT_CONFIGURED. HTTP-сбой сохраняет старый кеш и причину ошибки, но не обновляет возраст. Просроченные записи возвращаются с utilizationRatio=null, measured=false и complete=false; их исходные sequence/receivedNanos сохраняются. Возраст считается только по локальным монотонным часам Cruise Control, без вычитания UTC sampledAt.

Повтор sequence или sampledAt не обновляет локальное время получения и не создаёт второе измерение насыщения. Чужая loadSessionId не принимается. Смена sourceInstanceId или регресс sequence очищает текущие выводы с причиной SOURCE_RESET либо SEQUENCE_REGRESSION. Локальное ResourceEvidence.sourceGeneration при этом увеличивается и сохраняется в последующих свежих и просроченных результатах: управляющий цикл может сбросить историю, даже если пропустил промежуточный пустой кеш. SourceGeneration не является полем wire-протокола. Недоступность этих диагностик сама по себе не переводит источник клиентского SLO в METRICS_STALE.
