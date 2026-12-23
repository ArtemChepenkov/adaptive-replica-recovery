'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const { createServer } = require('node:http');
const fs = require('node:fs');
const path = require('node:path');

async function browserOrigin(base) {
  if (process.platform !== 'win32') return { origin: base };
  try {
    const reply = await fetch(`${base}/api/profiles`, { signal: AbortSignal.timeout(3000) });
    if (!reply.ok || !Array.isArray(await reply.json())) throw new Error('Runner is unavailable on Windows loopback');
    return { origin: base };
  } catch {
    // Some WSL configurations keep the Runner's loopback private to Linux.
    // Relay only this Runner origin over WSL, without publishing its port.
    const server = createServer((request, response) => {
      if (!request.url.startsWith('/') || request.url.startsWith('//')) {
        response.writeHead(400).end();
        return;
      }
      const args = ['--exec', 'curl', '-sS', '-i', '--max-time', '20', '-X', request.method];
      if (request.headers['content-type']) args.push('-H', `Content-Type: ${request.headers['content-type']}`);
      if (request.method === 'POST') args.push('--data-binary', '@-');
      args.push('--url', `${base}${request.url}`);
      const curl = spawn('wsl.exe', args, { windowsHide: true });
      const chunks = [];
      curl.stdout.on('data', chunk => chunks.push(chunk));
      curl.stderr.resume();
      curl.stdin.on('error', () => {});
      request.pipe(curl.stdin);
      curl.on('error', error => response.writeHead(502).end(error.message));
      curl.on('close', code => {
        if (response.writableEnded) return;
        const data = Buffer.concat(chunks);
        const boundary = data.indexOf('\r\n\r\n');
        const status = Number(/^HTTP\/\S+ (\d+)/.exec(data.toString('latin1', 0, boundary))?.[1]);
        if (code !== 0 || boundary < 0 || !status) {
          response.writeHead(502).end('WSL Runner did not reply');
          return;
        }
        const contentType = /^content-type:\s*(.+)$/im.exec(data.toString('latin1', 0, boundary))?.[1];
        response.writeHead(status, contentType ? { 'Content-Type': contentType } : {}).end(data.subarray(boundary + 4));
      });
    });
    await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
    return { origin: `http://127.0.0.1:${server.address().port}`, server };
  }
}

async function configureScenario(page, input, profile) {
  // The initializer can otherwise overwrite custom input when profiles arrive.
  await page.locator('#scenario:not([disabled])').waitFor();
  if (input) {
    assert.equal(input.schemaVersion, 2);
    await page.locator('details > summary').filter({ hasText: 'Изменить полную конфигурацию' }).click();
    await page.locator('#scenario-document').fill(JSON.stringify(input, null, 2));
    await page.locator('#apply-document').click();
  } else await page.locator('#scenario').selectOption({ value: profile });
}

async function waitForTerminalExperiment(page, origin, id, { timeoutMs = 240000, pollMs = 1000 } = {}) {
  const deadline = performance.now() + timeoutMs;
  while (performance.now() < deadline) {
    const reply = await page.request.get(`${origin}/api/experiments/${id}`);
    assert.ok(reply.ok(), `Runner returned ${reply.status()} while waiting for terminal state`);
    const current = await reply.json();
    assert.equal(current.id, id, 'Terminal state belongs to another experiment');
    if (['COMPLETED', 'FAILED', 'CANCELLED'].includes(current.state)) return current;
    await page.waitForTimeout(Math.min(pollMs, Math.max(0, deadline - performance.now())));
  }
  throw new Error(`Experiment ${id} did not reach a terminal state within ${timeoutMs} ms`);
}

async function observeUnknownControl(page, origin, id) {
  const rate = page.locator('#v2-rate').filter({ hasText: 'не подтверждён' });
  await rate.waitFor();
  const response = await page.request.get(`${origin}/api/experiments/${id}/metrics-v2`);
  assert.ok(response.ok(), 'Unknown control needs a successful independent metrics response');
  const latest = (await response.json()).at(-1);
  assert.ok(latest == null || latest.applied == null, 'Unknown display window was missed before confirmed actuation');
  const text = await page.locator('#v2-rate').textContent();
  assert.match(text, /не подтверждён/, 'UI left the unknown display window during the API request');
  return { unknownShownAsZero: false, unknownObservation: {
    scope: 'DOM_AND_API_BEFORE_CONFIRMED_ACTUATION', text,
    runnerElapsedNanos: latest?.runnerElapsedNanos ?? null
  } };
}

async function main() {
  const [base, profile, modulePath, channel, inputFile, outputDirectory] = process.argv.slice(2);
  assert(base && profile, 'Usage: acceptance-ui.cjs <runner-origin> <scenario.yaml> [playwright-module] [browser-channel]');
  const { chromium } = require(modulePath || 'playwright');
  const { origin, server } = await browserOrigin(base);
  let browser;
  try {
    browser = await chromium.launch({ channel: channel || undefined });
    const page = await browser.newPage();
    await page.goto(origin, { waitUntil: 'domcontentloaded' });
    let input;
    if (inputFile) {
      input = JSON.parse(fs.readFileSync(inputFile, 'utf8'));
    }
    await configureScenario(page, input, profile);
    const [response] = await Promise.all([
      page.waitForResponse(reply => reply.url() === `${origin}/api/experiments` && reply.request().method() === 'POST'),
      page.locator('#start-button').click()
    ]);
    assert.equal(response.status(), 202);
    if (input) assert.deepEqual(response.request().postDataJSON(), input, 'UI must submit the same complete CLI input');
    await page.waitForURL(url => url.origin === origin && /^\/experiments\/[0-9a-f-]{36}$/.test(url.pathname));
    const id = new URL(page.url()).pathname.split('/').at(-1);
    // The UI navigates immediately on success, which can discard the POST body.
    const record = await page.request.get(`${origin}/api/experiments/${id}`);
    assert.ok(record.ok(), `Runner returned ${record.status()} for ${id}`);
    const experiment = await record.json();
    assert.equal(experiment.id, id);
    if (!input) console.log(JSON.stringify(experiment));
    else {
      const unknown = await observeUnknownControl(page, origin, id);
      let activeSeen = false;
      for (let attempt = 0; attempt < 90; attempt++) {
        const samples = await (await page.request.get(`${origin}/api/experiments/${id}/metrics-v2`)).json();
        const latest = samples.at(-1);
        if (latest?.activeMovements > 0) { activeSeen = true; break; }
        await page.waitForTimeout(1000);
      }
      assert.ok(activeSeen, 'UI flow did not observe the same experiment recovering');
      if (outputDirectory) await page.screenshot({ path: path.join(outputDirectory, 'active.png'), fullPage: true });
      const [stopResponse] = await Promise.all([
        page.waitForResponse(reply => reply.url() === `${origin}/api/experiments/${id}/stop` && reply.request().method() === 'POST'),
        page.locator('#stop-button').click()
      ]);
      assert.ok([200, 202].includes(stopResponse.status()), 'Runner did not acknowledge the UI stop request');
      assert.equal((await stopResponse.json()).id, id, 'Stop acknowledgement belongs to another experiment');
      await waitForTerminalExperiment(page, origin, id);
      await page.goto(`${origin}/experiments/${id}/results`, { waitUntil: 'domcontentloaded' });
      await page.locator('#v2-results:not([hidden])').waitFor({ timeout: 20000 });
      assert.equal(await page.locator('#result-error').isVisible(), false);
      if (outputDirectory) await page.screenshot({ path: path.join(outputDirectory, 'results.png'), fullPage: true });
      console.log(JSON.stringify({ id, schemaVersion: 2, browserFlowPassed: true,
        sameExperimentId: new URL(page.url()).pathname === `/experiments/${id}/results`,
        ...unknown, stopHttpStatus: stopResponse.status(), payloadMatchesCliInput: true }));
    }
  } finally {
    try { await browser?.close(); }
    finally { server?.close(); }
  }
}

module.exports = { configureScenario, observeUnknownControl, waitForTerminalExperiment };
if (require.main === module) main().catch(error => { console.error(error); process.exitCode = 1; });
