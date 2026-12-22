import logging
import datetime
import os
import socket
import json
import sys
import threading
import time
from flask import Flask, request

app = Flask(__name__)
app.config['JSON_SORT_KEYS'] = False
logging.getLogger().setLevel(logging.INFO)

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

def invoke_function(args):
    """Core function invocation logic"""
    args['request-id'] = request.headers.get('X-Call-Id', 'unknown')
    is_cold = is_cold_start(args.pop('invocation-timestamp', None))
    args['income-timestamp'] = datetime.datetime.now().timestamp()

    # Set up storage environment variables
    for arg in ["MINIO_STORAGE_CONNECTION_URL", "MINIO_STORAGE_ACCESS_KEY", "MINIO_STORAGE_SECRET_KEY"]:
        if arg in args:
            os.environ[arg] = args[arg]
            del args[arg]

    # Set up NoSQL environment variables
    key_list = list(args.keys())
    for arg in key_list:
        if 'NOSQL_STORAGE_' in arg:
            os.environ[arg] = args[arg]
            del args[arg]

    begin = datetime.datetime.now()
    try:
        from function import handler
        cpu_begin = time.process_time()
        begin = datetime.datetime.now()
        ret = handler(args)
        end = datetime.datetime.now()
        cpu_time = (time.process_time() - cpu_begin) * 1_000_000
        logging.info("Function result: {}".format(ret))
        log_data = {"result": ret["result"]}
        if "measurement" in ret:
            log_data["measurement"] = ret["measurement"]

        results_time = (end - begin) / datetime.timedelta(microseconds=1)

        return {
            "begin": begin.strftime("%s.%f"),
            "end": end.strftime("%s.%f"),
            "request_id": args.get('request-id', 'unknown'),
            "results_time": results_time,
            "cpu_time": cpu_time,
            "is_cold": is_cold,
            "container_id": socket.gethostname(),
            "result": log_data,
        }
    except Exception as e:
        end = datetime.datetime.now()
        results_time = (end - begin) / datetime.timedelta(microseconds=1)
        logging.error(f"Error in function execution: {e}", exc_info=True)
        return {
            "begin": begin.strftime("%s.%f"),
            "end": end.strftime("%s.%f"),
            "request_id": args.get('request-id', 'unknown'),
            "results_time": results_time,
            "result": f"Error - invocation failed! Reason: {e}"
        }

@app.route('/_/health', methods=['GET'])
def health():
    """Kubernetes readiness/liveness probe target. Without this, kubelet
    kills and restarts the container repeatedly (CrashLoopBackOff) even
    though the app itself is running fine -- confirmed by hitting exactly
    this: clean Flask startup, then continuous 404s on this path, then
    repeated restarts."""
    return '', 200

@app.route('/', methods=['POST'])
def main():
    """OpenFaaS entry point"""
    try:
        if request.is_json:
            payload = request.get_json()
        else:
            payload = json.loads(request.data.decode('utf-8'))

        result = invoke_function(payload)
        return json.dumps(result), 200, {'Content-Type': 'application/json'}
    except Exception as e:
        logging.error(f"Error handling request: {e}", exc_info=True)
        return json.dumps({"error": str(e)}), 500, {'Content-Type': 'application/json'}

if __name__ == '__main__':
    ready_at = time.time()
    # Get port from environment or default to 8080
    port = int(os.getenv('PORT', '8080'))
    app.run(host='0.0.0.0', port=port, threaded=True)
