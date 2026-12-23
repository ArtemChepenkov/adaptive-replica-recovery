(async function () {
  'use strict';
  const ui = RunnerUi;
  const id = document.body.dataset.experimentId;
  const base = `/api/experiments/${encodeURIComponent(id)}`;
  try {
    const record = await ui.requestJson(base);
    ui.text('experiment-name', record.spec.name);
    ui.text('final-state', record.state);
    if (!ui.terminal(record.state)) {
      ui.error('result-error', 'Опыт ещё не завершён. Откройте «Графики и состояние», чтобы наблюдать за ним.');
      return;
    }
    const [summary, trace] = await Promise.all([
      ui.requestJson(`${base}/summary`), ui.requestJson(`${base}/events`)
    ]);
    ui.text('final-reason', summary.reason);
    ui.text('cleanup-state', summary.cleanup?.success ? 'Подтверждена' : 'Не подтверждена');
    ui.text('time-to-safe', ui.number(summary.timeToSafeSeconds, ' с'));
    ui.text('recovery-time', ui.number(summary.recoveryTimeSeconds, ' с'));
    ui.text('critical-seconds', ui.number(summary.criticalPartitionSeconds));
    ui.text('slo-violation', ui.number(summary.sloViolationTimeSeconds, ' с'));
    ui.text('max-p99', ui.number(summary.produceP99Ms, ' мс'));
    ui.text('mean-error', ui.percent(summary.errorRate));
    if (record.spec.schemaVersion === 2) {
      const measurement = await ui.requestJson(`${base}/measurement-summary`);
      const requests = ui.requestResults(measurement);
      const outcomes = measurement.requestOutcomes;
      document.getElementById('v2-results').hidden = false;
      ui.text('mean-error-label', 'Ошибки завершённых внутри H запросов');
      ui.text('mean-error-detail', `ERROR / (SUCCESS + ERROR), ${ui.number(requests.completed)} завершений`);
      ui.text('mean-error', ui.percent(requests.completionErrorRate));
      ui.text('slo-violation', ui.number(measurement.violationSeconds, ' с'));
      ui.text('latency-area', ui.number(measurement.latencyAreaMsSeconds));
      ui.text('measurement-coverage', `H: ${ui.number(measurement.horizonSeconds, ' с')}; наблюдали ${ui.number(measurement.coveredDurationSeconds, ' с')}; не покрыто ${ui.number(measurement.missingDurationSeconds, ' с')}. Завершение восстановления не сокращает H.`);
      ui.text('sample-coverage', `Пригодные SLO-измерения: ${ui.number(measurement.knownSloSeconds, ' с')}; нет измерений задержки: ${ui.number(measurement.missingLatencySeconds, ' с')}.`);
      ui.text('cohort-error', ui.percent(requests.cohortProblemRate));
      ui.text('cohort-counts', `Планировалось ${ui.number(requests.planned)}; не отправлено ${ui.number(requests.notSubmitted)}; неизвестный исход после ожидания ${ui.number(requests.unknown)}.`);
      ui.text('successful-rps', ui.number(requests.successfulRps));
      ui.text('trace-error', `Диагностика окон: взвешенная по времени доля ошибок ${ui.percent(summary.errorRate)}; это другая метрика, не доля запросов.`);
      const flags = [...(measurement.qualityFlags ?? []), ...(outcomes?.qualityFlags ?? [])];
      if (outcomes?.boundaryUncertain) flags.push('Граница H имеет транспортную неопределённость');
      if (!outcomes?.available) flags.push('Исходы запросов недоступны; неизвестные значения не заменены нулями');
      if (outcomes?.available && !outcomes.drainComplete) flags.push('Ожидание исходов после H неполное');
      ui.text('measurement-flags', flags.join(' · ') || 'Полнота подтверждена');
      if (record.spec.measurement.noRecoveryControl) ui.text('recovery-time', 'Контроль без восстановления');
    }
    const coverage = [];
    if (!summary.riskDataComplete) coverage.push(`Показатели риска неполные: ${ui.number(summary.missingRiskSeconds, ' с')} без измерений.`);
    if (summary.missingLatencySeconds > 0) coverage.push(`Задержки не измерены на интервале ${ui.number(summary.missingLatencySeconds, ' с')}.`);
    if (!summary.diagnosticDataComplete) coverage.push('Ресурсная диагностика неполная.');
    ui.text('coverage', coverage.length ? coverage.join(' ') : 'Все предусмотренные интервалы измерений покрыты.');
    ui.text('result-location', `Каталог запуска в настроенном хранилище Runner: ${id}/`);
    ui.text('files-state', summary.filesComplete
      ? 'Сохранены experiment.json, metrics.csv, decisions.jsonl, events.log и summary.json.'
      : 'Полнота файлов результата не подтверждена.');
    if (record.spec.schemaVersion === 2) ui.text('files-state', 'В каталоге запуска сохранены также metrics-v2.jsonl, measurement-summary.json и отметки источника. Полнота указана в качестве результата.');
    document.getElementById('simulation-notice').hidden = !(document.body.dataset.simulated === 'true'
      || trace.events.some(event => event.message === 'SIMULATED_TEST_LAB_NO_PHYSICAL_INFRASTRUCTURE'));
    ui.events('events', trace.events);
  } catch (error) {
    ui.error('result-error', error.message);
  }
})();
