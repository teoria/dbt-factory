"""Stands between dbt and bigquery-emulator, and answers like BigQuery where the emulator (0.8.1) does not.

- The emulator calls every statement a SELECT. dbt asks for the kind of statement, and for the table that it made.
- `create schema` succeeds, but the dataset is only there after it is made through the API.
- After loading a small file it does not say that it is done.
- It cannot list routines, or say what someone may do. There are no routines, and everything is allowed.
- A missing table is an internal error, and so is a dataset that already exists. BigQuery says 404 and 409.
- Every `create` and `drop` takes memory that it never gives back, and it breaks at 2 GB. So it is started again before that, on
  the same database file.
"""
import http.server
import json
import re
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request

NAME = r"`?([\w-]+)`?\.`?([\w-]+)`?(?:\.`?([\w-]+)`?)?"
KINDS = [(r"create\s+(?:or\s+replace\s+)?table\s+" + NAME + r".*?\bas\b", "CREATE_TABLE_AS_SELECT"), (r"create\s+(?:or\s+replace\s+)?view\b", "CREATE_VIEW"),
         (r"create\s+schema\s+(?:if\s+not\s+exists\s+)?" + NAME, "CREATE_SCHEMA"), (r"create\s+table\b", "CREATE_TABLE"), (r"drop\s+table\b", "DROP_TABLE"),
         (r"insert\b", "INSERT"), (r"update\b", "UPDATE"), (r"delete\b", "DELETE"), (r"merge\b", "MERGE"), (r"(?:select|with|\()", "SELECT")]


def kind(sql):
    sql = re.sub(r"/\*.*?\*/|--[^\n]*", " ", sql, flags=re.S).strip()
    return next(((name, m) for pattern, name in KINDS if (m := re.match(pattern, sql, re.S | re.I))), ("SCRIPT", None))


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Emulator:
    def __init__(self, program, project, folder):
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self.program, self.project, self.folder, self.lock = program, project, folder, threading.Lock()
        self.start()

    def start(self):
        port = free_port()
        self.url = f"http://127.0.0.1:{port}"
        with open(self.folder / "log", "a") as log:
            self.process = subprocess.Popen(
                [self.program, f"--project={self.project}", "--host=127.0.0.1", f"--port={port}", f"--grpc-port={free_port()}",
                 "--log-level=error", f"--database={self.folder / 'data.db'}"], stdout=log, stderr=log)
        for _ in range(600):
            try:
                self.opener.open(f"{self.url}/bigquery/v2/projects/{self.project}/datasets", timeout=30).close()
                return
            except urllib.error.HTTPError as e:
                raise AssertionError(e.read().decode())
            except OSError:
                assert self.process.poll() is None, (self.folder / "log").read_text()
                time.sleep(0.1)
        raise AssertionError("bigquery-emulator does not answer")

    def stop(self):
        self.process.terminate()
        try:
            self.process.wait(10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()

    def send(self, method, path, body, headers):
        with self.lock:
            if int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(self.process.pid)])) > 1_200_000:  # KB
                self.stop()
                self.start()
            try:
                a = self.opener.open(urllib.request.Request(self.url + path, body, headers, method=method), timeout=60)
                return a.status, a.headers, a.read()
            except urllib.error.HTTPError as e:
                return e.code, e.headers, e.read()


def start(emulator):
    project, send = emulator.project, emulator.send

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def answer(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0)) or None
            keep = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "accept-encoding", "content-length")}
            status, headers, data = send(self.command, self.path, body, keep)
            if re.search(r"/routines(\?|$)", self.path):
                status, data = 200, b"{}"
            elif self.path.split("?")[0].endswith(":testIamPermissions"):
                status, data = 200, body
            if status in (400, 500) and re.search(rb"[Nn]ot found|is not found", data):
                status, data = 404, json.dumps({"error": {"code": 404, "message": json.loads(data)["error"]["message"],
                                                          "errors": [{"reason": "notFound"}]}}).encode()
            elif status == 500 and b"is already created" in data:
                status, data = 409, b'{"error": {"code": 409, "message": "Already Exists", "errors": [{"reason": "duplicate"}]}}'
            elif status == 200 and b'"configuration"' in data:
                job = json.loads(data)
                if "uploadType=multipart" in self.path:
                    job.setdefault("status", {"state": "DONE"})
                    data = json.dumps(job).encode()
                if query := job["configuration"].get("query"):
                    name, m = kind(query["query"])
                    job.setdefault("statistics", {}).setdefault("query", {})["statementType"] = name
                    if name == "CREATE_TABLE_AS_SELECT":
                        query["destinationTable"] = dict(zip(("projectId", "datasetId", "tableId"), m.groups() if m[3] else (project, m[1], m[2])))
                    if name == "CREATE_SCHEMA" and self.command == "POST" and not job["configuration"].get("dryRun"):
                        send("POST", f"/bigquery/v2/projects/{project}/datasets", json.dumps(
                            {"datasetReference": {"projectId": project, "datasetId": m[2]}}).encode(), {"Content-Type": "application/json"})
                    data = json.dumps(job).encode()
            self.send_response(status)
            for k, v in headers.items():
                if k.lower() not in ("content-length", "transfer-encoding", "connection", "date"):
                    self.send_header(k, v)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = answer

        def log_message(self, *a):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server
