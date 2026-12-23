'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const jsRoot = path.resolve(__dirname, '../../experiment-platform/experiment-runner/src/main/resources/static/js');

test('all shipped UI scripts parse, including the complete results-page flow', () => {
  for (const file of ['ui.js', 'start-experiment.js', 'active-experiment.js', 'results-experiment.js']) {
    assert.doesNotThrow(() => new vm.Script(fs.readFileSync(path.join(jsRoot, file), 'utf8'), { filename: file }));
  }
});

test('V2 profile selection requires explicit groups and preserves its complete CLI payload', () => {
  const ui = loadUi();
  const profile = { schemaVersion: 2, seed: 1, slo: { produceP99Ms: 2500, maxErrorRate: .03 },
    measurement: { horizon: 'PT2M', cohortDrainTimeout: 'PT30S', noRecoveryControl: false },
    recovery: { control: { mode: 'COORDINATED', throttle: { initialBytesPerSecond: 1048576 },
      concurrency: { initial: 2 }, observation: {}, reaction: {}, progress: {} } } };
  assert.equal(ui.method(profile), 'COORDINATED');
  assert.equal(ui.method({ ...profile, measurement: { noRecoveryControl: true } }), 'NO_RECOVERY_CONTROL');
  assert.doesNotThrow(() => ui.validateProfile(profile));
  assert.throws(() => ui.validateProfile({ ...profile, measurement: null }), /measurement/);
  const output = ui.withOverrides(profile, { produceP99Ms: '2500', maxErrorRate: '0.03', seed: '1' });
  assert.equal(JSON.stringify(output), JSON.stringify(profile));
  assert.deepEqual(output.recovery.control, profile.recovery.control);
});

test('V2 display preserves requested/applied distinction, signed progress and unknown request outcomes', () => {
  const ui = loadUi();
  const values = ui.controlValues({ requested: { rateBytesPerSecond: 2097152, concurrency: 1 }, applied: null,
    activeMovements: 3, progress: { netBytesPerSecond: -1048576, measured: true } });
  assert.equal(values.requestedRate, 2);
  assert.equal(values.appliedRate, null);
  assert.equal(values.appliedConcurrency, null);
  assert.equal(values.active, 3);
  assert.equal(values.progress, -1);
  assert.equal(ui.requestResults({ requestOutcomes: null }).completionErrorRate, null);
  const outcomes = ui.requestResults({ requestOutcomes: { available: true,
    completedInH: { completed: 100, successful: 97, errors: 3, errorRate: .03, successfulRps: 9.7 },
    plannedInH: { planned: 120, submitted: 115, errors: 4, unknownAfterDrain: 5, notSubmitted: 5, problemOutcomeRate: .075 } } });
  assert.equal(outcomes.completionErrorRate, .03);
  assert.equal(outcomes.cohortProblemRate, .075);
});

test('real V2 start form POST equals exported CLI JSON without adding control defaults', async () => {
  const profile = { schemaVersion: 2, name: 'form', seed: 3,
    slo: { produceP99Ms: 100, maxErrorRate: .01 }, measurement: { horizon: '1m' },
    recovery: { control: { mode: 'COORDINATED', throttle: { initialBytesPerSecond: 1048576 },
      concurrency: {}, observation: {}, reaction: {}, progress: {} } } };
  const elements = new Map(), posts = [], blobs = [];
  function element(id) {
    if (!elements.has(id)) elements.set(id, { value: '', options: [], disabled: false, textContent: '',
      addEventListener(event, callback) { this[event] = callback; }, reportValidity: () => true,
      replaceChildren() { this.options = []; this.value = ''; },
      appendChild(child) { this.options.push(child); if (!this.value) this.value = child.value; }, click() {} });
    return elements.get(id);
  }
  const context = vm.createContext({ Intl, AbortController, setTimeout() {}, clearTimeout() {},
    document: { body: { dataset: {} }, getElementById: element, createElement: () => ({ click() {} }) },
    window: { addEventListener() {}, location: { assign() {} } }, jsyaml: { JSON_SCHEMA: {}, load: JSON.parse },
    Blob: function (parts) { this.text = parts.join(''); }, URL: { createObjectURL(blob) { blobs.push(blob.text); return 'blob:fixture'; }, revokeObjectURL() {} },
    fetch: async (url, options) => {
      let body = [];
      if (url === '/api/profiles') body = [{ name: 'v2.yaml', yaml: JSON.stringify(profile) }];
      if (options.method === 'POST') { posts.push(options.body); body = { id: 'accepted' }; }
      return { ok: true, json: async () => body };
    }
  });
  vm.runInContext(fs.readFileSync(path.join(jsRoot, 'ui.js'), 'utf8'), context);
  vm.runInContext(fs.readFileSync(path.join(jsRoot, 'start-experiment.js'), 'utf8'), context);
  await new Promise(resolve => setImmediate(resolve));
  element('export-document').click();
  await element('experiment-form').submit({ preventDefault() {} });
  assert.equal(posts.length, 1);
  assert.deepEqual(JSON.parse(posts[0]), JSON.parse(blobs[0]));
  assert.deepEqual(JSON.parse(posts[0]), profile);
});

function loadUi(fetch, extra = {}) {
  const context = vm.createContext({ Intl, setTimeout, clearTimeout, AbortController, fetch, ...extra });
  vm.runInContext(fs.readFileSync(path.join(jsRoot, 'ui.js'), 'utf8'), context);
  return context.RunnerUi;
}

function renderPage(script, responses, dataset = {}) {
  const elements = new Map(), charts = new Map(), calls = [];
  function element(id) {
    if (!elements.has(id)) elements.set(id, { id, hidden: true, disabled: false, textContent: '', addEventListener() {}, replaceChildren() {} });
    return elements.get(id);
  }
  const context = vm.createContext({ Intl, AbortController,
    document: { body: { dataset: { experimentId: 'v2-run', ...dataset } }, getElementById: element },
    window: { addEventListener() {} }, setTimeout() {}, clearTimeout() {},
    Chart: function (target, config) { this.data = config.data; this.update = () => {}; this.destroy = () => {}; charts.set(target.id, this); },
    fetch: async url => { calls.push(url); if (!(url in responses)) throw new Error(`unexpected request ${url}`);
      return { ok: true, json: async () => responses[url] }; }
  });
  vm.runInContext(fs.readFileSync(path.join(jsRoot, 'ui.js'), 'utf8'), context);
  vm.runInContext(fs.readFileSync(path.join(jsRoot, script), 'utf8'), context);
  return { elements, charts, calls };
}

test('V2 active page uses monotonic samples, keeps unconfirmed limits unknown and shows draining', async () => {
  const base = '/api/experiments/v2-run';
  const record = { state: 'RUNNING', spec: { name: 'v2', schemaVersion: 2,
    measurement: { horizon: 'PT1M', noRecoveryControl: false }, slo: { produceP99Ms: 100, maxErrorRate: .01 },
    recovery: { control: { mode: 'COORDINATED' } } },
    timeline: { faultConfirmed: { elapsedNanos: 1000000000 } } };
  const page = renderPage('active-experiment.js', { [base]: record, [`${base}/events`]: { events: [], decisions: [] },
    [`${base}/metrics-v2`]: [{ runnerElapsedNanos: 3000000000, sourceAgeNanos: 500000000,
      row: { timestamp: '1990-01-01T00:00:00Z', produceP99Ms: null, remainingBytes: 1048576 },
      requested: { rateBytesPerSecond: 2097152, concurrency: 1 }, applied: null, activeMovements: 3,
      progress: { netBytesPerSecond: -1048576, measured: true }, admissionState: 'DRAINING_TO_LIMIT',
      phase: 'PROTECTING', actionStatus: 'APPLYING', decisionReason: 'EARLY_PROTECTION', qualityFlags: [] }] }, { schemaVersion: '2' });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(page.elements.get('current-throttle').textContent, 'нет данных');
  assert.match(page.elements.get('current-progress').textContent, /-1.*измерено/);
  assert.match(page.elements.get('v2-admission').textContent, /активные завершаются/);
  assert.deepEqual(Array.from(page.charts.get('throttle-chart').data.datasets[0].data), [null]);
  assert.deepEqual(Array.from(page.charts.get('throttle-chart').data.datasets[1].data), [2]);
  assert.match(page.charts.get('latency-chart').data.labels[0], /^2 с$/);
  assert.ok(page.calls.includes(`${base}/metrics-v2`));
  assert.ok(!page.calls.includes(`${base}/metrics`));
});

test('V2 result page does not substitute weighted trace error for unavailable request outcomes', async () => {
  const base = '/api/experiments/v2-run';
  const page = renderPage('results-experiment.js', {
    [base]: { state: 'FAILED', spec: { name: 'partial', schemaVersion: 2, measurement: { noRecoveryControl: true } } },
    [`${base}/summary`]: { reason: 'PARTIAL', errorRate: .25 },
    [`${base}/events`]: { events: [] },
    [`${base}/measurement-summary`]: { horizonSeconds: 60, coveredDurationSeconds: 20, missingDurationSeconds: 40,
      knownSloSeconds: 10, missingLatencySeconds: 50, violationSeconds: null, latencyAreaMsSeconds: null,
      requestOutcomes: { available: false, qualityFlags: ['REQUEST_LOG_MISSING'] }, qualityFlags: ['MEASUREMENT_INCOMPLETE'] }
  });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(page.elements.get('mean-error').textContent, 'нет данных');
  assert.equal(page.elements.get('cohort-error').textContent, 'нет данных');
  assert.match(page.elements.get('measurement-coverage').textContent, /40 с/);
  assert.match(page.elements.get('trace-error').textContent, /25/);
  assert.equal(page.elements.get('recovery-time').textContent, 'Контроль без восстановления');
  assert.match(page.elements.get('measurement-flags').textContent, /REQUEST_LOG_MISSING/);
});

test('UI overrides only SLO inputs and seed; preserves full experiment and does not mutate profile', () => {
  const source = { schemaVersion: 1, seed: 1, slo: { produceP99Ms: 100, maxErrorRate: 0.01, maxViolationTime: '2m' },
    recovery: { throttlePolicy: 'AIMD' }, load: { schedule: [{ duration: '30s', requestsPerSecond: 100 }] },
    resources: { profile: 'test-lab-only' }, fault: { target: 'broker-2', at: '1s' } };
  const before = JSON.stringify(source);
  const result = loadUi().withOverrides(source, { produceP99Ms: '120', maxErrorRate: '0.02', seed: '77' });
  assert.equal(JSON.stringify(source), before);
  assert.equal(result.seed, 77);
  assert.equal(result.slo.produceP99Ms, 120);
  assert.equal(result.slo.maxErrorRate, 0.02);
  assert.equal(result.slo.maxViolationTime, '2m');
  for (const field of ['recovery', 'load', 'resources', 'fault']) assert.deepEqual(result[field], source[field]);
});

test('UI rejects empty inputs, invalid SLO and imprecise seed rather than rounding a Java long', () => {
  const ui = loadUi();
  const source = { slo: { produceP99Ms: 100, maxErrorRate: 0.01 } };
  for (const values of [
    { produceP99Ms: '', maxErrorRate: '0.01', seed: '1' },
    { produceP99Ms: '100', maxErrorRate: '2', seed: '1' },
    { produceP99Ms: '100', maxErrorRate: '0.01', seed: '9007199254740993' },
    { produceP99Ms: '100', maxErrorRate: '0.01', seed: '1.5' }
  ]) assert.throws(() => ui.withOverrides(source, values));
  assert.throws(() => ui.withOverrides({ ...source, seed: 9007199254740992 },
    { produceP99Ms: '100', maxErrorRate: '0.01', seed: '1' }), /точно/);
  assert.equal(ui.number(null), 'нет данных');
  assert.equal(ui.percent(undefined), 'нет данных');
  assert.equal(ui.number(0), '0');
});

test('API errors retain field and status; ambiguous POST is not retried', async () => {
  let calls = 0;
  const rejected = loadUi(async () => {
    calls++;
    return { ok: false, status: 400, json: async () => ({ field: 'slo.maxErrorRate', detail: 'must be in [0,1]' }) };
  });
  await assert.rejects(rejected.requestJson('/api/experiments', { method: 'POST' }), error => {
    assert.equal(error.status, 400);
    assert.match(error.message, /slo.maxErrorRate/);
    assert.equal(error.ambiguous, undefined);
    return true;
  });
  assert.equal(calls, 1);
  calls = 0;
  const lost = loadUi(async () => { calls++; throw new Error('connection lost'); });
  await assert.rejects(lost.requestJson('/api/experiments', { method: 'POST' }), error => error.ambiguous === true);
  assert.equal(calls, 1);
  const serverFailed = loadUi(async () => ({ ok: false, status: 500, json: async () => ({ detail: 'storage failed' }) }));
  await assert.rejects(serverFailed.requestJson('/api/experiments', { method: 'POST' }), error => error.ambiguous === true);
});

test('poll does not overlap requests when one endpoint fails before the other endpoints settle', async () => {
  let settleMetrics;
  let settleEvents;
  const calls = [];
  const scheduled = [];
  const errors = [];
  const elements = new Map();
  function element(id) {
    if (!elements.has(id)) elements.set(id, { disabled: false, textContent: '', addEventListener() {} });
    return elements.get(id);
  }
  const context = vm.createContext({
    document: { body: { dataset: { experimentId: 'run-1' } }, getElementById: element },
    window: { addEventListener() {} },
    setTimeout: callback => { scheduled.push(callback); return scheduled.length; },
    clearTimeout() {},
    RunnerUi: {
      requestJson(url) {
        calls.push(url);
        if (url.endsWith('/metrics')) return new Promise(resolve => { settleMetrics = resolve; });
        if (url.endsWith('/events')) return new Promise(resolve => { settleEvents = resolve; });
        return Promise.reject(new Error('offline'));
      },
      error: (id, value) => errors.push(value)
    }
  });
  vm.runInContext(fs.readFileSync(path.join(jsRoot, 'active-experiment.js'), 'utf8'), context);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(calls.length, 3);
  assert.equal(scheduled.length, 0);
  settleMetrics([]);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(scheduled.length, 0);
  settleEvents({ events: [], decisions: [] });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(scheduled.length, 1);
  assert.match(errors[0], /offline/);
});

test('Stop stays disabled and sends only one POST after repeated clicks and a lost response', async () => {
  const elements = new Map();
  const postCalls = [];
  const errors = [];
  function element(id) {
    if (!elements.has(id)) elements.set(id, { disabled: false, textContent: '',
      addEventListener(event, handler) { this.handler = handler; } });
    return elements.get(id);
  }
  const context = vm.createContext({
    document: { body: { dataset: { experimentId: 'run-1' } }, getElementById: element },
    window: { addEventListener() {} }, setTimeout() {}, clearTimeout() {},
    RunnerUi: {
      requestJson(url, options) {
        if (!options?.method) return new Promise(() => {});
        postCalls.push(url);
        return Promise.reject(new Error('lost response'));
      },
      error: (id, value) => errors.push(value)
    }
  });
  vm.runInContext(fs.readFileSync(path.join(jsRoot, 'active-experiment.js'), 'utf8'), context);
  const button = element('stop-button');
  await Promise.all([button.handler(), button.handler()]);
  assert.equal(button.disabled, true);
  assert.deepEqual(postCalls, ['/api/experiments/run-1/stop']);
  assert.match(errors[0], /lost response/);
});

test('BFCache restore reloads pages so stopped polling and disabled forms are not reused', () => {
  const handlers = {};
  let reloads = 0;
  loadUi(undefined, { window: {
    addEventListener(event, callback) { handlers[event] = callback; },
    location: { reload() { reloads++; } }
  } });
  handlers.pageshow({ persisted: false });
  assert.equal(reloads, 0);
  handlers.pageshow({ persisted: true });
  assert.equal(reloads, 1);
});
