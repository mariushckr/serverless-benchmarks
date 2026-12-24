const http = require('http');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const os = require('os');

const PORT = process.env.PORT || 8080;
let readyAt = null;
let firstInvocation = true;

function isColdStart(sentAtMs) {
  if (!firstInvocation) {
    return false;
  }
  firstInvocation = false;
  const sentAt = Number(sentAtMs);
  return readyAt === null || sentAtMs === undefined || !Number.isFinite(sentAt)
    || sentAt / 1000 < readyAt;
}

const server = http.createServer((req, res) => {
  if (req.method === 'GET' && req.url === '/_/health') {
    // Defensive addition, not confirmed strictly required for Knative's
    // default probe behavior -- added proactively given the same missing
    // route caused a silent crash-loop on OpenFaaS.
    res.writeHead(200);
    res.end();
    return;
  }

  if (req.method !== 'POST') {
    res.writeHead(405, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'Method not allowed' }));
    return;
  }

  let body = '';
  req.on('data', (chunk) => { body += chunk; });
  req.on('end', async () => {
    let args = {};
    try {
      args = body ? JSON.parse(body) : {};
    } catch (e) {
      res.writeHead(400, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Invalid JSON payload' }));
      return;
    }

    const requestId = args['request-id'] || crypto.randomUUID();
    delete args['request-id'];
    const cold = isColdStart(args['invocation-timestamp']);
    delete args['invocation-timestamp'];

    // Storage credentials arrive as deploy-time env vars, already set in
    // process.env by the time this process starts -- no payload
    // extraction needed here, unlike Momos.

    let result, status, func;
    try {
      func = require('/function/function.js');
    } catch (e) {
      result = { error: e.message };
      status = 'error';
    }
    const cpuStart = process.cpuUsage();
    const begin = Date.now() / 1000;
    const fnStart = process.hrtime();
    if (func) {
      try {
        result = await func.handler(args);
        status = 'ok';
      } catch (e) {
        result = { error: e.message };
        status = 'error';
      }
    }
    const fnElapsed = process.hrtime(fnStart);
    const resultsTimeMicro = fnElapsed[0] * 1e6 + fnElapsed[1] / 1e3;
    const end = Date.now() / 1000;
    const cpu = process.cpuUsage(cpuStart);

    const output = {
      begin: String(begin),
      end: String(end),
      request_id: requestId,
      results_time: resultsTimeMicro,
      cpu_time: cpu.user + cpu.system,
      is_cold: cold,
      container_id: os.hostname(),
      result: { result: result, status: status },
    };

    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(output));
  });
});

process.on('SIGTERM', () => process.exit(0));

server.listen(PORT, '0.0.0.0', () => {
  readyAt = Date.now() / 1000;
  console.log(`Knative worker listening on port ${PORT}`);
});
