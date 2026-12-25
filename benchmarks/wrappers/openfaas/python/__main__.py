import datetime
import os
import signal
import socket
import threading
import time
import uuid

from flask import Flask, request, jsonify
from waitress import serve

app = Flask(__name__)

PORT = int(os.environ.get("PORT", 5000))
ready_at = None
first_invocation = True
_first_lock = threading.Lock()
# One call at a time per pod, like Knative's concurrency limit of 1; further calls wait here
_invoke_lock = threading.Lock()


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


@app.route("/", methods=["POST"])
def main():
    args = request.get_json(force=True, silent=True) or {}
    with _invoke_lock:
        return jsonify(invoke(args))


def invoke(args):
    request_id = args.get("request-id") or str(uuid.uuid4())
    args["request-id"] = request_id
    args["income-timestamp"] = datetime.datetime.now().timestamp()
    cold = is_cold_start(args.pop("invocation-timestamp", None))

    from function import handler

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

    return {
        "begin": str(begin.timestamp()),
        "end": str(end.timestamp()),
        "request_id": request_id,
        "results_time": (end - begin) / datetime.timedelta(microseconds=1),
        "cpu_time": cpu_time,
        "is_cold": cold,
        "container_id": socket.gethostname(),
        "result": {"result": result, "status": status},
    }


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    ready_at = time.time()
    serve(app, host="127.0.0.1", port=PORT, channel_timeout=605)
