'use strict';

// Real browser against the shipped launch page, with explicitly fake HTTP APIs.
// This is a driver regression, not Kafka acceptance or a performance result.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { createServer } = require('node:http');
const { configureScenario, observeUnknownControl, waitForTerminalExperiment } = require('./acceptance-ui.cjs');
const web = path.resolve(__dirname, '../../experiment-platform/experiment-runner/src/main/resources');
const modulePath = process.env.TASK14_PLAYWRIGHT_MODULE;

test('terminal wait polls the real API until cleanup finishes and times out if it never finishes',
  { skip: !modulePath, timeout: 30000 }, async t => {
    let calls = 0, finish = true;
    const server = createServer((request, response) => {
      if (request.url === '/api/experiments/own') {
        calls++;
        response.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify({
          id: 'own', state: finish && calls >= 3 ? 'CANCELLED' : 'CLEANING_UP'
        }));
      } else response.writeHead(200, { 'Content-Type': 'text/html' }).end('<body>Fake Runner</body>');
    });
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
    const origin = `http://127.0.0.1:${server.address().port}`;
    let browser;
    try {
      browser = await require(modulePath).chromium.launch({ channel: process.env.TASK14_BROWSER_CHANNEL || undefined });
      const page = await browser.newPage();
      await page.goto(origin);
      await t.test('CLEANING_UP is not terminal, even when an async browser predicate returns false', async () => {
        const record = await waitForTerminalExperiment(page, origin, 'own', { timeoutMs: 2000, pollMs: 10 });
        assert.equal(record.state, 'CANCELLED');
        assert.equal(calls, 3);
      });
      await t.test('a stuck cleanup is a failure, never an accepted result', async () => {
        finish = false;
        calls = 0;
        await assert.rejects(waitForTerminalExperiment(page, origin, 'own', { timeoutMs: 100, pollMs: 10 }), /terminal|Timeout/i);
        assert.ok(calls > 0);
      });
    } finally {
      try { await browser?.close(); }
      finally { await new Promise(resolve => server.close(resolve)); }
    }
  });

test('terminal wait rejects failed API replies and a different experiment identity', async () => {
  const page = reply => ({ request: { get: async () => reply }, waitForTimeout: async () => {} });
  await assert.rejects(waitForTerminalExperiment(page({ ok: () => false, status: () => 503 }), 'http://runner', 'own'), /503/);
  await assert.rejects(waitForTerminalExperiment(page({ ok: () => true, status: () => 200,
    json: async () => ({ id: 'other', state: 'CANCELLED' }) }), 'http://runner', 'own'), /another experiment/);
});

test('custom CLI input survives delayed profile loading and the closed editor in the real page',
  { skip: !modulePath, timeout: 30000 }, async () => {
    const { chromium } = require(modulePath);
    const browser = await chromium.launch({ channel: process.env.TASK14_BROWSER_CHANNEL || undefined });
    try {
      const page = await browser.newPage();
      page.setDefaultTimeout(1500);
      const input = { schemaVersion: 2, name: 'custom-input', seed: 42,
        slo: { produceP99Ms: 2500, maxErrorRate: 0.03 },
        measurement: { horizon: 'PT3M', cohortDrainTimeout: 'PT30S', noRecoveryControl: false },
        recovery: { control: { mode: 'COORDINATED', throttle: { initialBytesPerSecond: 2097152 },
          concurrency: { initial: 2 }, observation: {}, reaction: {}, progress: {} } } };
      const readyProfile = { ...input, name: 'ready-profile', seed: 17 };
      const origin = 'http://127.0.0.1:19845';
      await page.route(`${origin}/**`, async route => {
        const url = new URL(route.request().url());
        if (url.pathname === '/api/profiles') {
          await new Promise(resolve => setTimeout(resolve, 300));
          return route.fulfill({ json: [{ name: 'ready.yaml', yaml: JSON.stringify(readyProfile) }] });
        }
        if (url.pathname === '/api/experiments') {
          return route.fulfill(route.request().method() === 'POST'
            ? { status: 202, json: { id: '00000000-0000-0000-0000-000000000001' } } : { json: [] });
        }
        if (url.pathname === '/') return route.fulfill({ contentType: 'text/html',
          body: fs.readFileSync(path.join(web, 'templates/index.html'), 'utf8') });
        if (url.pathname.startsWith('/js/') || url.pathname.startsWith('/vendor/')) {
          return route.fulfill({ contentType: 'application/javascript',
            body: fs.readFileSync(path.join(web, 'static', url.pathname), 'utf8') });
        }
        return route.fulfill({ contentType: 'text/html', body: '<body>Fake acceptance API</body>' });
      });
      await page.goto(origin, { waitUntil: 'domcontentloaded' });
      assert.equal(await page.locator('#scenario-document').isVisible(), false);
      await configureScenario(page, input, 'ready.yaml');
      // Allow the delayed initializer to finish: a race would restore readyProfile.
      await page.waitForTimeout(500);
      const [response] = await Promise.all([
        page.waitForResponse(reply => reply.url() === `${origin}/api/experiments` && reply.request().method() === 'POST'),
        page.locator('#start-button').click()
      ]);
      assert.equal(response.status(), 202);
      assert.deepEqual(response.request().postDataJSON(), input);
    } finally { await browser.close(); }
  });

test('unknown display requires an actual unknown window and cannot accept zero or failed telemetry',
  { skip: !modulePath, timeout: 30000 }, async t => {
    let samples = [], status = 200;
    const server = createServer((request, response) => {
      response.writeHead(status, { 'Content-Type': 'application/json' }).end(JSON.stringify(samples));
    });
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
    const origin = `http://127.0.0.1:${server.address().port}`;
    const { chromium } = require(modulePath);
    let browser;
    try {
      browser = await chromium.launch({ channel: process.env.TASK14_BROWSER_CHANNEL || undefined });
      const page = await browser.newPage();
      page.setDefaultTimeout(300);
      const display = text => page.setContent(`<strong id="v2-rate">${text}</strong>`);
      await t.test('no samples yet is an unknown state, with a retained DOM witness', async () => {
        await display('R: запрос — / применено не подтверждён МиБ/с');
        const evidence = await observeUnknownControl(page, origin, 'own');
        assert.equal(evidence.unknownShownAsZero, false);
        assert.match(evidence.unknownObservation.text, /не подтверждён/);
        assert.equal(evidence.unknownObservation.runnerElapsedNanos, null);
      });
      await t.test('unknown sampled actuation retains the sample clock', async () => {
        samples = [{ applied: null, runnerElapsedNanos: 19 }];
        const evidence = await observeUnknownControl(page, origin, 'own');
        assert.equal(evidence.unknownObservation.runnerElapsedNanos, 19);
      });
      await t.test('a confirmed API value cannot be claimed as an unknown observation', async () => {
        samples = [{ applied: { rateBytesPerSecond: 1048576 } }];
        await assert.rejects(observeUnknownControl(page, origin, 'own'), /window was missed/);
      });
      await t.test('zero in the UI is a failure, even with unknown API data', async () => {
        samples = [{ applied: null }];
        await display('R: запрос — / применено 0 МиБ/с');
        await assert.rejects(observeUnknownControl(page, origin, 'own'), /Timeout/);
      });
      await t.test('an unavailable API is not evidence of unknown actuation', async () => {
        status = 503;
        await display('R: запрос — / применено не подтверждён МиБ/с');
        await assert.rejects(observeUnknownControl(page, origin, 'own'), /successful independent metrics response/);
      });
    } finally {
      try { await browser?.close(); }
      finally { await new Promise(resolve => server.close(resolve)); }
    }
  });
