'use strict';
const os = require('os');
const redis = require('redis');
const client = require('prom-client');

const QUEUE_NAME    = process.env.MOMOS_IMAGE_NAME;
const RESULTS_QUEUE = process.env.MOMOS_RESULTS_QUEUE || 'stream-results';
const REDIS_HOST    = process.env.REDIS_HOST || 'redis-momos';
const REDIS_PORT    = parseInt(process.env.REDIS_PORT || '6379', 10);

const PUSHGATEWAY     = process.env.PUSHGATEWAY_URL || '';
const FUNCTION_NAME   = process.env.FUNCTION_NAME || QUEUE_NAME;
const WORKER_INSTANCE = process.env.HOSTNAME || os.hostname();

const REQUESTED_AT = process.env.MOMOS_REQUESTED_AT;

const QUEUE_WAIT_SECONDS = 30;

if (!QUEUE_NAME) {
  console.error('MOMOS_IMAGE_NAME environment variable is not set');
  process.exit(1);
}

let readyAt = null;
let firstInvocation = true;

const registry = new client.Registry();
const jobDuration = new client.Histogram({
  name: 'worker_job_duration_seconds',
  help: 'Time spent executing the job',
  labelNames: ['function_name'],
  buckets: [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30],
  registers: [registry],
});
const queueWait = new client.Histogram({
  name: 'worker_job_queue_wait_seconds',
  help: 'Time the job waited in the queue before pickup',
  labelNames: ['function_name'],
  buckets: [0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30],
  registers: [registry],
});
const coldStartGauge = new client.Gauge({
  name: 'container_coldstart_seconds',
  help: 'Time from the container request until the worker is connected to Redis',
  labelNames: ['function_name'],
  registers: [registry],
});
const jobsTotal = new client.Counter({
  name: 'worker_jobs_total',
  help: 'Jobs processed',
  labelNames: ['function_name', 'status'],
  registers: [registry],
});

const gateway = PUSHGATEWAY
  ? new client.Pushgateway(
      PUSHGATEWAY.startsWith('http') ? PUSHGATEWAY : `http://${PUSHGATEWAY}`, {}, registry)
  : null;

async function pushMetrics(invocationId) {
  if (!gateway) return;
  try {
    await gateway.push({
      jobName: 'worker',
      groupings: { function_name: FUNCTION_NAME, instance: WORKER_INSTANCE },
    });
  } catch (err) {
    console.warn(`[${invocationId}] failed to push metrics: ${err.message}`);
  }
}

function redisOptions() {
  return {
    socket: {
      host: REDIS_HOST,
      port: REDIS_PORT,
      keepAlive: 5000,
      connectTimeout: 5000,
      reconnectStrategy: () => 2000,
    },
    pingInterval: 30000,
  };
}

const subscriber = redis.createClient(redisOptions());
const publisher  = redis.createClient(redisOptions());
subscriber.on('error', (err) => console.error('Redis subscriber error:', err.message));
publisher.on('error',  (err) => console.error('Redis publisher error:', err.message));

async function handleInvocation(raw) {
  let invocation;
  try {
    invocation = JSON.parse(raw);
  } catch (e) {
    console.error('Could not parse invocation message:', e.message, 'raw:', raw);
    return;
  }

  const invocationId = invocation.invocationId || 'unknown';
  const timestamp    = invocation.timestamp !== undefined ? invocation.timestamp : Date.now();
  const imageId      = invocation.imageId || 'unknown';

  let args = {};
  const rawPayload = invocation.payload || '{}';
  try {
    const parsed = typeof rawPayload === 'string' ? JSON.parse(rawPayload) : rawPayload;
    args = typeof parsed === 'object' && parsed !== null ? parsed : { payload: parsed };
  } catch (_) {
    args = { payload: rawPayload };
  }
  args['request-id'] = invocationId;

  // Move storage credentials from the payload into env vars
  ['MINIO_STORAGE_CONNECTION_URL', 'MINIO_STORAGE_ACCESS_KEY', 'MINIO_STORAGE_SECRET_KEY']
    .forEach((key) => {
      if (key in args) {
        process.env[key] = args[key];
        delete args[key];
      }
    });
  Object.keys(args).forEach((key) => {
    if (key.startsWith('NOSQL_STORAGE_')) {
      process.env[key] = args[key];
      delete args[key];
    }
  });

  const isCold = firstInvocation && readyAt !== null && timestamp / 1000 < readyAt;
  firstInvocation = false;

  if (invocation.timestamp !== undefined) {
    const waited = (Date.now() - Number(invocation.timestamp)) / 1000;
    if (Number.isFinite(waited)) {
      queueWait.labels(FUNCTION_NAME).observe(waited);
    }
  }

  let ret, error;
  let begin    = Date.now() / 1000;
  let start    = process.hrtime();
  let cpuStart = process.cpuUsage();
  try {
    const func = require('/function/function.js');
    cpuStart = process.cpuUsage();
    begin    = Date.now() / 1000;
    start    = process.hrtime();
    ret = await func.handler(args);
  } catch (e) {
    error = e;
  }
  const elapsed     = process.hrtime(start);
  const end         = Date.now() / 1000;
  const computeTime = elapsed[0] * 1e6 + elapsed[1] / 1e3;
  const cpu         = process.cpuUsage(cpuStart);

  jobDuration.labels(FUNCTION_NAME).observe(computeTime / 1e6);
  jobsTotal.labels(FUNCTION_NAME, error ? 'error' : 'success').inc();
  if (error) {
    console.error('Error in function execution:', error);
  }

  const result = {
    status:       error ? 'failed' : 'success',
    begin,
    end,
    compute_time: computeTime,
    results_time: computeTime,
    cpu_time:     cpu.user + cpu.system,
    request_id:   invocationId,
    is_cold:      isCold,
    container_id: WORKER_INSTANCE,
    result:       error ? null : ret,
  };
  if (error) {
    result.error = `${error.name}: ${error.message}`;
  }

  const resultPayload = { invocationId, imageId, timestamp, result };
  let message;
  try {
    message = JSON.stringify(resultPayload);
  } catch (e) {
    console.error(`[${invocationId}] result is not JSON serializable: ${e.message}`);
    Object.assign(result, {
      status: 'failed', error: `Result is not JSON serializable: ${e.message}`, result: null,
    });
    message = JSON.stringify(resultPayload);
  }
  await publisher.rPush(RESULTS_QUEUE, message);
  console.log(`[${invocationId}] result pushed to ${RESULTS_QUEUE}`);

  await pushMetrics(invocationId);
}

function isShutdownSignal(raw) {
  try {
    const msg = JSON.parse(raw);
    return typeof msg === 'object' && msg !== null && msg.type === 'shutdown';
  } catch (_) {
    return false;
  }
}

async function connectWithRetry(redisClient) {
  while (true) {
    try {
      await redisClient.connect();
      await redisClient.ping();
      return;
    } catch (err) {
      console.error(`Redis not reachable: ${err.message} — retrying in 2s`);
      if (redisClient.isOpen) {
        await redisClient.disconnect().catch(() => {});
      }
      await new Promise((r) => setTimeout(r, 2000));
    }
  }
}

async function main() {
  console.log(`Momos worker starting — listening on queue '${QUEUE_NAME}' `
    + `(Redis ${REDIS_HOST}:${REDIS_PORT})`);
  if (!gateway) {
    console.log('PUSHGATEWAY_URL not set — Prometheus metrics disabled');
  }

  await connectWithRetry(subscriber);
  await connectWithRetry(publisher);

  readyAt = Date.now() / 1000;
  if (REQUESTED_AT) {
    const coldStart = Date.now() / 1000 - parseInt(REQUESTED_AT, 10) / 1000;
    coldStartGauge.labels(FUNCTION_NAME).set(coldStart);
    console.log(`Ready after a cold start of ${coldStart.toFixed(3)}s`);
    await pushMetrics('cold start');
  }

  while (true) {
    try {
      const item = await subscriber.blPop(
        [`${QUEUE_NAME}:control`, QUEUE_NAME], QUEUE_WAIT_SECONDS);
      if (!item) continue;

      if (isShutdownSignal(item.element)) {
        console.log(`Shutdown signal received on '${QUEUE_NAME}', exiting gracefully.`);
        await subscriber.quit();
        await publisher.quit();
        process.exit(0);
      }

      console.log(`Received invocation from queue '${QUEUE_NAME}'`);
      await handleInvocation(item.element);
    } catch (err) {
      console.error('Worker loop error:', err.message);
      await new Promise((r) => setTimeout(r, 2000));
    }
  }
}

main().catch((err) => {
  console.error('Fatal error:', err);
  process.exit(1);
});
