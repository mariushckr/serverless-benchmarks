import datetime
import json
import os
import signal
import socket
import sys
import threading
import time
import uuid

from flask import Flask, request, jsonify

app = Flask(__name__)

PORT = int(os.environ.get("PORT", 8080))
ready_at = None
first_invocation = True
_first_lock = threading.Lock()


def is_cold_start(sent_at_ms) -> bool:
    """Like Momos: only the container's first call can be cold, and only if it was sent before
    the container was ready. Without a send time the first call counts as cold."""
    global first_invocation
    with _first_lock:
        first, first_invocation = first_invocation, False
    if not first:
        return False
    try:
        return ready_at is None or float(sent_at_ms) / 1000 < ready_at
    except (TypeError, ValueError):
        return True


@app.route("/_/health", methods=["GET"])
def health():
    """Defensive addition, not confirmed strictly required for Knative's
    default probe behavior (which may just be a TCP check) -- added
    proactively given the exact same missing route caused a silent
    crash-loop on OpenFaaS. Cheap to include either way."""
    return "", 200


@app.route("/", methods=["POST"])
def main():
    args = request.get_json(force=True, silent=True) or {}
    request_id = args.get("request-id") or str(uuid.uuid4())
    args["request-id"] = request_id
    args["income-timestamp"] = datetime.datetime.now().timestamp()
    cold = is_cold_start(args.pop("invocation-timestamp", None))

    # Storage credentials arrive as deploy-time env vars (kn service
    # create/update --env), already set in os.environ by the time this
    # process starts -- no payload extraction needed, unlike Momos.

    if "/" not in sys.path:
        sys.path.insert(0, "/")
    from function.function import handler

    cpu_begin = time.process_time()
    begin = datetime.datetime.now()
    try:
        result = handler(args)
        status = "ok"
    except Exception as e:
        result = {"error": str(e)}
        status = "error"
    end = datetime.datetime.now()
    cpu_time = (time.process_time() - cpu_begin) * 1_000_000

    output = {
        "begin": str(begin.timestamp()),
        "end": str(end.timestamp()),
        "request_id": request_id,
        "results_time": (end - begin) / datetime.timedelta(microseconds=1),
        "cpu_time": cpu_time,
        "is_cold": cold,
        "container_id": socket.gethostname(),
        "result": {"result": result, "status": status},
    }

    return jsonify(output)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))
    ready_at = time.time()
    app.run(host="0.0.0.0", port=PORT)
