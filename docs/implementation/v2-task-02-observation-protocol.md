# V2 Task 2 — протокол наблюдений и действий

Дата: 29 ноября 2026 года.

Добавлены неизменяемые Java-контракты ObservationSnapshotV2, ObservationBarrier и ControlStatusV2. Они не связывают сборку Cruise Control с Gradle-проектом платформы: общий интерфейс — JSON и проверочные fixtures.

Snapshot содержит идентификаторы запуска и источника, sequence, UTC и source elapsed, rolling SLO, закрытые epochs, счётчики planned/submitted/completed/successful, отдельные RPS, pending count/age, barrier и статистику после неё. Для отсутствующей задержки используется null. Ошибки считаются по завершениям; неизвестный исход после drain не превращается в успешное или ошибочное фактическое завершение.

Конструкторы проверяют неотрицательные согласованные счётчики, конечные значения, порядок percentiles, отсутствие задержки при нуле успехов, последовательные неперекрывающиеся epochs и принадлежность barrier источнику. Коллекции защищены от внешней мутации. Добавлена проверка: число ошибок окна не превосходит число реальных ошибок за запуск.

Статус разделяет requested/applied, C/A, фазу управления и состояние допуска. Частичное применение не выдаётся за единый подтверждённый R. Отдельный observationBarrier сохраняет последнее подтверждённое поколение, даже если новое действие ещё выполняется. Отрицательный чистый прогресс допускается как рост отставания; unknown — null.

В snapshot добавлены qualityFlags для недостатка или потери наблюдений. Обычное удаление устаревших записей из ограниченного хвоста не означает потерю актуальной статистики.

Полное описание полей и часов: [protocol.md](C:/diplom/docs/experiments/coordinated-v2/protocol.md).

## Проверочные данные и hash

Есть три общих fixtures: protocol.json, control-canonical.json и control-canonical.sha256 в `C:/diplom/experiment-platform/common-model/src/test/resources/coordinated-v2/`.

Canonical документ содержит только нормализованные slo и recovery.control. Ключи рекурсивно сортируются, durations записываются ISO-8601, числа имеют согласованное представление, UTF-8 без BOM/пробелов/финального перевода строки. Это собственный формат протокола, не реализация RFC JCS.

Эталонный SHA-256: `9f07b50e6b5defd5e886e72e11927391979b6b33ad4e882f1643c7eebccdd586`.

Python независимо рассчитывает canonical bytes и digest; Java проверяет сериализацию DTO, точные bytes и digest. Источник в Task4 также проверяется на совпадение с этим эталоном. Проверка ожидаемых hash/session перед запуском Cruise Control — последующие задачи.

## Проверка и граница готовности

До реализации подтверждён RED отсутствующих DTO. Затем проверены round-trip, null/unknown, partial apply, независимая barrier, ошибки счётчиков, immutable collections и canonical hash. Jackson добавлен только в test dependencies common-model.

Команда: `./gradlew :common-model:test` из `/mnt/c/diplom/experiment-platform` с Java17. Финальная общая проверка и XML-результаты сохраняются в [каталоге проверки](C:/diplom/results/coordinated-v2/implementation-2026-11-29).

Контракт не доказывает физическое применение настроек или выигрыш метода. Времена разных процессов напрямую не вычитаются. Свежесть sequence и допустимость факта для нового решения проверит потребитель в Cruise Control.


## Итог общей проверки

BUILD SUCCESSFUL; все14Gradle-задач выполнены заново. common-model: 35 тестов, failures=0, errors=0, skipped=0; load-generator: 80 тестов, failures=0, errors=0, skipped=0; experiment-runner: 212 тестов, failures=0, errors=0, skipped=1 . Единственный пропуск — физический Docker-тест, включаемый отдельно. Журнал: [gradle-test.log](C:/diplom/results/coordinated-v2/implementation-2026-11-29/gradle-test.log); [сводка и hashes исходников](C:/diplom/results/coordinated-v2/implementation-2026-11-29/test-summary.json).
