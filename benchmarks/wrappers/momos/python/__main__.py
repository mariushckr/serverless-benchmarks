import datetime
import json
import logging
import os
import socket
import sys
import time

import redis
from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    push_to_gateway,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("momos.wrapper")

os.environ.setdefault("MINIO_STORAGE_CONNECTION_URL", "minio-sebs:9000")
os.environ.setdefault("MINIO_STORAGE_ACCESS_KEY", "minioadmin")
os.environ.setdefault("MINIO_STORAGE_SECRET_KEY", "minioadmin")

QUEUE_NAME = os.environ["MOMOS_IMAGE_NAME"]
RESULTS_QUEUE = os.environ.get("MOMOS_RESULTS_QUEUE", "stream-results")
REDIS_HOST = os.environ.get("REDIS_HOST", "redis-momos")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))

PUSHGATEWAY = os.environ.get("PUSHGATEWAY_URL", "")
FUNCTION_NAME = os.environ.get("FUNCTION_NAME", QUEUE_NAME)
WORKER_INSTANCE = os.environ.get("HOSTNAME", socket.gethostname())

REQUESTED_AT = os.environ.get("MOMOS_REQUESTED_AT")

ready_at = None
first_invocation = True

_JOB_DURATION_BUCKETS = [.05, .1, .25, .5, 1, 2.5, 5, 10, 30]
_QUEUE_WAIT_BUCKETS = [.01, .05, .1, .5, 1, 5, 10, 30]

REGISTRY = CollectorRegistry()

JOB_DURATION = Histogram(
    "worker_job_duration_seconds",
    "Time spent executing the job",
    ["function_name"],
    buckets=_JOB_DURATION_BUCKETS,
    registry=REGISTRY,
)
QUEUE_WAIT = Histogram(
    "worker_job_queue_wait_seconds",
    "Time the job waited in the queue before pickup",
    ["function_name"],
    buckets=_QUEUE_WAIT_BUCKETS,
    registry=REGISTRY,
)
COLD_START = Gauge(
    "container_coldstart_seconds",
    "Time from the container request until the worker is connected to Redis",
    ["function_name"],
    registry=REGISTRY,
)
JOBS_TOTAL = Counter(
    "worker_jobs_total",
    "Jobs processed",
    ["function_name", "status"],
    registry=REGISTRY,
)

QUEUE_WAIT_SECONDS = 30


def get_redis() -> redis.Redis:
    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        socket_keepalive=True,
        health_check_interval=30,
        socket_connect_timeout=5,
        socket_timeout=QUEUE_WAIT_SECONDS + 10,
    )


def _push_metrics(invocation_id: str) -> None:
    """Push the registry to the Pushgateway (best-effort)."""
    if not PUSHGATEWAY:
        return
    try:
        push_to_gateway(
            PUSHGATEWAY,
            job="worker",
            grouping_key={"function_name": FUNCTION_NAME, "instance": WORKER_INSTANCE},
            registry=REGISTRY,
        )
    except OSError as exc:
        logger.warning(f"[{invocation_id}] failed to push metrics: {exc}")


def handle_invocation(r: redis.Redis, raw: str):
    """
    Parse one invocation message, run the function, push the result.

    Invocation message shape (JSON):
    {
        "invocationId":  "<uuid>",
        "imageId":       "<image-name>",
        "payload":       "<string>",        // may be a JSON string or plain text
        "timestamp":     <epoch-millis>     // optional, used for queue wait and cold starts
    }

    Result message shape pushed to the results queue:
    {
        "invocationId": "<uuid>",
        "imageId":      "<image-name>",
        "timestamp":    <epoch-millis>,
        "result":       { ... }             // full timing + function output
    }
    """
    try:
        invocation = json.loads(raw)
    except json.JSONDecodeError as e:
        logger.error(f"Could not parse invocation message: {e} raw={raw!r}")
        return

    invocation_id = invocation.get("invocationId", "unknown")
    timestamp = invocation.get("timestamp", int(time.time() * 1000))
    image_id = invocation.get("imageId", "unknown")

    raw_payload = invocation.get("payload", "{}")
    try:
        args = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
    except (json.JSONDecodeError, TypeError):
        args = {"payload": raw_payload}
    if not isinstance(args, dict):
        args = {"payload": args}

    args["request-id"] = invocation_id

    for key in ["MINIO_STORAGE_CONNECTION_URL", "MINIO_STORAGE_ACCESS_KEY",
                "MINIO_STORAGE_SECRET_KEY"]:
        if key in args:
            os.environ[key] = args.pop(key)
    for key in list(args.keys()):
        if key.startswith("NOSQL_STORAGE_"):
            os.environ[key] = args.pop(key)

    # Cold only if the invocation had to wait for this container: a prewarmed container's
    # first invocation was queued after the container was ready
    global first_invocation
    is_cold = first_invocation and ready_at is not None and timestamp / 1000 < ready_at
    first_invocation = False

    enqueued_at = invocation.get("timestamp")
    if enqueued_at is not None:
        try:
            QUEUE_WAIT.labels(FUNCTION_NAME).observe(time.time() - float(enqueued_at) / 1000)
        except (TypeError, ValueError) as exc:
            logger.warning(f"[{invocation_id}] could not compute queue wait: {exc}")

    begin = datetime.datetime.now()
    start_monotonic = time.monotonic()
    cpu_begin = time.process_time()
    try:
        if "/" not in sys.path:
            sys.path.insert(0, "/")
        from function.function import handler
        cpu_begin = time.process_time()
        begin = datetime.datetime.now()
        start_monotonic = time.monotonic()
        ret = handler(args)
        elapsed = time.monotonic() - start_monotonic
        end = datetime.datetime.now()
        cpu_time = (time.process_time() - cpu_begin) * 1_000_000

        JOB_DURATION.labels(FUNCTION_NAME).observe(elapsed)
        JOBS_TOTAL.labels(FUNCTION_NAME, "success").inc()

        result = {
            "status": "success",
            "begin": begin.strftime("%s.%f"),
            "end": end.strftime("%s.%f"),
            "request_id": invocation_id,
            "results_time": elapsed * 1_000_000,
            "cpu_time": cpu_time,
            "is_cold": is_cold,
            "container_id": WORKER_INSTANCE,
            "result": ret,
        }
    except Exception as e:
        elapsed = time.monotonic() - start_monotonic
        end = datetime.datetime.now()
        cpu_time = (time.process_time() - cpu_begin) * 1_000_000

        JOB_DURATION.labels(FUNCTION_NAME).observe(elapsed)
        JOBS_TOTAL.labels(FUNCTION_NAME, "error").inc()
        logger.exception(f"Error in function execution: {e}")

        result = {
            "status": "failed",
            "error": f"{type(e).__name__}: {e}",
            "begin": begin.strftime("%s.%f"),
            "end": end.strftime("%s.%f"),
            "request_id": invocation_id,
            "results_time": elapsed * 1_000_000,
            "cpu_time": cpu_time,
            "is_cold": is_cold,
            "container_id": WORKER_INSTANCE,
            "result": None,
        }

    result_payload = {
        "invocationId": invocation_id,
        "imageId": image_id,
        "timestamp": timestamp,
        "result": result,
    }
    try:
        message = json.dumps(result_payload)
    except (TypeError, ValueError) as e:
        logger.error(f"[{invocation_id}] result is not JSON serializable: {e}")
        result.update(status="failed", error=f"Result is not JSON serializable: {e}", result=None)
        message = json.dumps(result_payload)
    r.rpush(RESULTS_QUEUE, message)
    logger.info(f"[{invocation_id}] result pushed to {RESULTS_QUEUE}")

    _push_metrics(invocation_id)


def is_shutdown_signal(raw: str) -> bool:
    try:
        msg = json.loads(raw)
    except json.JSONDecodeError:
        return False
    return isinstance(msg, dict) and msg.get("type") == "shutdown"


def main():
    logger.info(
        f"Momos worker starting — listening on queue '{QUEUE_NAME}' "
        f"(Redis {REDIS_HOST}:{REDIS_PORT})"
    )
    if not PUSHGATEWAY:
        logger.info("PUSHGATEWAY_URL not set — Prometheus metrics disabled")

    r = get_redis()
    while True:
        try:
            r.ping()
            break
        except (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError) as e:
            logger.error(f"Redis not reachable: {e} — retrying in 2s")
            time.sleep(2)

    global ready_at
    ready_at = time.time()
    if REQUESTED_AT:
        cold_start = time.time() - int(REQUESTED_AT) / 1000
        COLD_START.labels(FUNCTION_NAME).set(cold_start)
        logger.info(f"Ready after a cold start of {cold_start:.3f}s")
        _push_metrics("cold start")

    while True:
        try:
            item = r.blpop([f"{QUEUE_NAME}:control", QUEUE_NAME], timeout=QUEUE_WAIT_SECONDS)
            if item is None:
                continue
            _, raw = item

            if is_shutdown_signal(raw):
                logger.info(f"Shutdown signal received on '{QUEUE_NAME}', exiting gracefully.")
                break

            logger.info(f"Received invocation from queue '{QUEUE_NAME}'")
            handle_invocation(r, raw)

        except (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError) as e:
            logger.error(f"Redis connection lost: {e} — retrying in 2s")
            time.sleep(2)
            r = get_redis()

        except Exception:
            logger.exception("Unexpected error in worker loop")


if __name__ == "__main__":
    main()
