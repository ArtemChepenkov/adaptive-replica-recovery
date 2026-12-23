(function () {
  'use strict';
  const ui = RunnerUi;
  const id = document.body.dataset.experimentId;
  const base = `/api/experiments/${encodeURIComponent(id)}`;
  const stop = document.getElementById('stop-button');
  const charts = {};
  let disposed = false;
  let timer;
  let stopRequested = false;
  let chartError = '';
  let version2 = document.body.dataset.schemaVersion === '2';

  function line(label, color, dashed = false) {
    return { label, data: [], borderColor: color, backgroundColor: color,
      borderWidth: 2, pointRadius: 1, spanGaps: false, tension: 0,
      borderDash: dashed ? [6, 5] : [] };
  }

  if (typeof Chart === 'undefined') {
    chartError = 'Не удалось загрузить локальную библиотеку графиков.';
  } else {
    const definitions = {
      latency: [line('p99', '#156b67'), line('SLO', '#c27528', true)],
      throttle: [line('Применённый R', '#4269a5'), line('Запрошенный R', '#c27528', true)],
      remaining: [line('Данные', '#156b67')],
      error: [line('Ошибки', '#9f4c65'), line('Предел SLO', '#c27528', true)],
      concurrency: [line('Применённый C', '#4269a5'), line('Запрошенный C', '#c27528', true), line('Активные A', '#156b67')]
    };
    for (const [name, datasets] of Object.entries(definitions)) {
      charts[name] = new Chart(document.getElementById(`${name}-chart`), {
        type: 'line', data: { labels: [], datasets },
        options: { responsive: true, maintainAspectRatio: false, animation: false,
          interaction: { mode: 'index', intersect: false },
          plugins: { legend: { labels: { usePointStyle: true, boxWidth: 8, font: { size: 11 } } } },
          scales: { x: { grid: { display: false }, ticks: { maxTicksLimit: 6, maxRotation: 0, font: { size: 10 } } },
            y: { beginAtZero: true, ticks: { maxTicksLimit: 5, font: { size: 10 } }, grid: { color: '#edf0ef' } } }
        }
      });
    }
  }

  function updateCharts(points, record) {
    const slo = record.spec.slo;
    const metrics = version2 ? points.map(point => point.row) : points;
    const fault = record.timeline?.faultConfirmed?.elapsedNanos;
    const labels = version2 ? points.map(point => ui.number((point.runnerElapsedNanos - (fault ?? 0)) / 1e9, ' с'))
      : metrics.map(row => new Date(row.timestamp).toLocaleTimeString('ru-RU'));
    const controls = version2 ? points.map(point => ui.controlValues(point)) : [];
    const values = {
      latency: [metrics.map(row => row.produceP99Ms), metrics.map(() => slo.produceP99Ms)],
      throttle: version2 ? [controls.map(value => value.appliedRate), controls.map(value => value.requestedRate)]
        : [metrics.map(row => row.throttleBytesPerSecond == null ? null : row.throttleBytesPerSecond / 1048576), []],
      remaining: [metrics.map(row => row.remainingBytes == null ? null : row.remainingBytes / 1048576)],
      error: [metrics.map((row, index) => row.errorRate == null || version2 && !(points[index].windowCompleted > 0) ? null : row.errorRate * 100), metrics.map(() => slo.maxErrorRate * 100)],
      concurrency: version2 ? [controls.map(value => value.appliedConcurrency), controls.map(value => value.requestedConcurrency), controls.map(value => value.active)] : [[], [], []]
    };
    for (const [name, chart] of Object.entries(charts)) {
      chart.data.labels = labels;
      values[name].forEach((data, index) => { chart.data.datasets[index].data = data; });
      chart.update('none');
    }
  }

  async function poll() {
    if (disposed) return;
    let terminal = false;
    try {
      const responses = await Promise.allSettled([
        ui.requestJson(base), ui.requestJson(`${base}/${version2 ? 'metrics-v2' : 'metrics'}`), ui.requestJson(`${base}/events`)
      ]);
      const rejected = responses.find(response => response.status === 'rejected');
      if (rejected) throw rejected.reason;
      const [record, metrics, trace] = responses.map(response => response.value);
      if (record.spec.schemaVersion === 2 && !version2) { version2 = true; return; }
      if (disposed) return;
      ui.text('experiment-name', record.spec.name);
      ui.text('experiment-state', record.state);
      ui.text('update-time', `Обновлено ${new Date().toLocaleTimeString('ru-RU')}`);
      ui.text('run-reason', record.reason ? `Причина: ${record.reason}` : '');
      const point = metrics.at(-1);
      const latest = version2 ? point?.row : point;
      ui.text('current-throttle', ui.number(latest?.throttleBytesPerSecond == null ? null : latest.throttleBytesPerSecond / 1048576));
      ui.text('current-remaining', ui.number(latest?.remainingBytes == null ? null : latest.remainingBytes / 1048576, ' МиБ'));
      ui.text('current-progress', `Сокращение отставания: ${ui.number(latest?.progressBytesPerSecond == null ? null : latest.progressBytesPerSecond / 1048576, ' МиБ/с')}`);
      const decision = trace.decisions.at(-1);
      ui.text('constraint-state', decision?.constraintState);
      ui.text('last-decision', decision
        ? `${ui.timestamp(decision.timestamp)} · ${decision.lastAction ?? decision.action ?? 'действие не передано'} · ${decision.reason ?? 'причина не передана'}`
        : 'Решений пока нет.');
      if (version2) {
        const values = ui.controlValues(point ?? {});
        const noRecovery = record.spec.measurement.noRecoveryControl;
        document.getElementById('v2-control').hidden = false;
        document.getElementById('v2-concurrency-panel').hidden = false;
        ui.text('method-name', ui.method(record.spec));
        ui.text('v2-rate', `R: запрос ${ui.number(values.requestedRate)} / применено ${values.appliedRate == null ? 'не подтверждён' : ui.number(values.appliedRate)} МиБ/с`);
        ui.text('v2-concurrency', `C: запрос ${ui.number(values.requestedConcurrency)} / применено ${values.appliedConcurrency == null ? 'не подтверждён' : ui.number(values.appliedConcurrency)}`);
        ui.text('v2-active', `Активные перемещения A: ${ui.number(values.active)}`);
        ui.text('v2-phase', point?.phase);
        ui.text('v2-admission', point?.admissionState === 'DRAINING_TO_LIMIT' ? 'DRAINING: новые перемещения ограничены, активные завершаются' : point?.admissionState);
        ui.text('v2-action', point?.actionStatus);
        const times = point?.actionTiming;
        const seconds = value => ui.number(value == null ? null : value / 1e9, ' с');
        ui.text('v2-timing', `Часы CC: решение ${seconds(times?.decidedCcElapsedNanos)}, применение ${seconds(times?.applyStartedCcElapsedNanos)}, подтверждение ${seconds(times?.confirmedCcElapsedNanos)}, эффект ${seconds(times?.effectCcElapsedNanos)}. Барьер на часах генератора: ${seconds(times?.barrierSourceElapsedNanos)}. Эти часы не совмещаются с осью Runner.`);
        const timeline = record.timeline;
        ui.text('v2-lifecycle', `От начала Runner: отказ ${seconds(timeline?.faultConfirmed?.elapsedNanos)}; запрос операции ${seconds(timeline?.recoveryStarted?.elapsedNanos)}; принятие ${seconds(timeline?.recoveryAccepted?.elapsedNanos)}; первая активность ${seconds(timeline?.firstObservedActive?.elapsedNanos)}; завершение ${seconds(timeline?.recoveryFinished?.elapsedNanos)}; фазы контроля ${seconds(timeline?.controlPhasesActivated?.elapsedNanos)}.`);
        ui.text('v2-probe', point?.probeOutcome);
        ui.text('v2-age', `Возраст источника в момент замера: ${ui.number(point?.sourceAgeNanos == null ? null : point.sourceAgeNanos / 1e9, ' с')}`);
        ui.text('v2-horizon', `H: ${record.spec.measurement.horizon}; ${record.timeline?.measurementStopped ? 'сбор измерений остановлен' : 'сбор измерений продолжается'}`);
        ui.text('chart-clock', `${record.timeline?.faultConfirmed ? 'Ось времени: секунды от подтверждённого отказа' : 'Ось времени: секунды от начала запуска; отказ ещё не подтверждён'}. До 512 последних выборок; полный журнал сохранён в результате.`);
        ui.text('current-throttle', noRecovery ? 'Без восстановления' : ui.number(values.appliedRate));
        ui.text('current-progress', `P: ${ui.number(values.progress, ' МиБ/с')} · ${point?.progress?.measured ? 'измерено' : 'оценка / нет измерения'}`);
        ui.text('constraint-state', point?.admissionState);
        ui.text('last-decision', point?.decisionReason);
      }
      const warnings = trace.events.filter(event => event.severity === 'WARNING' || event.severity === 'ERROR');
      const quality = version2 ? point?.qualityFlags ?? [] : [];
      ui.text('warnings', [...warnings.map(event => event.message), ...quality].join('\n') || 'Предупреждений пока нет.');
      const simulated = document.body.dataset.simulated === 'true'
        || trace.events.some(event => event.message === 'SIMULATED_TEST_LAB_NO_PHYSICAL_INFRASTRUCTURE');
      document.getElementById('simulation-notice').hidden = !simulated;
      ui.events('events', trace.events);
      updateCharts(metrics, record);
      terminal = ui.terminal(record.state);
      stop.disabled = stopRequested || terminal || Boolean(record.timeline?.measurementStopped) || ['STOPPING', 'CLEANING_UP'].includes(record.state);
      document.getElementById('results-link').hidden = !terminal;
      if (terminal) stop.textContent = 'Опыт завершён';
      ui.error('poll-error', chartError);
    } catch (error) {
      ui.error('poll-error', `${error.message} Данные могут быть устаревшими. Повторный опрос через секунду.`);
    } finally {
      if (!disposed && !terminal) timer = setTimeout(poll, 1000);
    }
  }

  stop.addEventListener('click', async () => {
    if (stopRequested) return;
    stopRequested = true;
    stop.disabled = true;
    stop.textContent = 'Остановка запрошена…';
    try {
      await ui.requestJson(`${base}/stop`, { method: 'POST' });
      ui.error('stop-error', '');
    } catch (error) {
      ui.error('stop-error', `${error.message} Проверьте состояние опыта. Повторный запрос автоматически не отправляется.`);
    }
  });
  window.addEventListener('pagehide', () => {
    disposed = true;
    clearTimeout(timer);
    Object.values(charts).forEach(chart => chart.destroy());
  });
  poll();
})();
