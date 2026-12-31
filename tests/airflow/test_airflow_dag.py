"""Runs the DAG in a real Airflow, against a local git remote, a stand-in for GitHub's API and recorded answers.

Airflow has its own Python here, as it should on a worker. FACTORY_BIN is the `factory` command from the project's.
"""
import base64
import http.cookiejar
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")
AIRFLOW_2 = airflow.__version__.startswith("2.")

HERE, REPO = Path(__file__).resolve().parent, Path(__file__).resolve().parents[2]
FACTORY = os.environ.get("FACTORY_BIN", str(REPO / ".venv/bin/factory"))


class GitHub(BaseHTTPRequestHandler):
    def do_GET(self):
        self.answer(self.server.pulls if "page=1" in self.path and "page=10" not in self.path.split("&")[-1] else [])

    def do_POST(self):
        pull = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert self.headers["Authorization"] == "Bearer github-secret"
        url = f"https://github.test/pull/{len(self.server.pulls) + 1}"
        self.server.pulls.append({**pull, "html_url": url, "head": {"ref": pull["head"], "repo": {"full_name": "me/shop"}}})
        self.answer(self.server.pulls[-1])

    def answer(self, body):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def log_message(self, *_):
        pass


class World:
    """One running Airflow with a few copies of the DAG, each with its own settings."""

    def __init__(self, tmp):
        self.tmp, self.remote, port = tmp, tmp / "remote.git", free_port()
        source, bin_dir = tmp / "source", tmp / "bin"
        shutil.copytree(REPO / "tests/project", source / "analytics")  # the dbt project is a folder of the repository
        for args in (["init", "-q", "-b", "main"], ["add", "-A"],
                     ["-c", "user.name=t", "-c", "user.email=t@localhost", "commit", "-q", "-m", "start"],
                     ["clone", "-q", "--bare", ".", str(self.remote)]):
            subprocess.run(["git", *args], cwd=source, check=True)
        bin_dir.mkdir()
        (bin_dir / "claude").symlink_to(HERE / "fake_claude.py")
        self.github = HTTPServer(("127.0.0.1", 0), GitHub)
        self.pulls = self.github.pulls = []
        threading.Thread(target=self.github.serve_forever, daemon=True).start()
        self.write_dags()
        self.url = f"http://127.0.0.1:{port}"
        env = {**os.environ, "PATH": f"{bin_dir}{os.pathsep}{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}",
               "AIRFLOW_HOME": str(tmp / "airflow"), "AIRFLOW__CORE__DAGS_FOLDER": str(tmp / "dags"),
               "AIRFLOW__CORE__LOAD_EXAMPLES": "False", "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS": "True",
               "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": "False", "AIRFLOW__API__PORT": str(port),
               "AIRFLOW__API__BASE_URL": self.url, "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": f"{self.url}/execution/",
               "AIRFLOW_CONN_FACTORY_GITHUB": '{"conn_type": "generic", "password": "github-secret"}',
               "AIRFLOW_CONN_FACTORY_CLAUDE": '{"conn_type": "generic", "password": "sk-ant-oat01-claude-secret"}',
               "AIRFLOW__LOGGING__WORKER_LOG_SERVER_PORT": str(free_port()),
               "AIRFLOW__LOGGING__TRIGGER_LOG_SERVER_PORT": str(free_port()),
               "NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"}
        if AIRFLOW_2:
            # Airflow 2 runs one task at a time on its own SQLite, which would hide what this checks.
            env |= {"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": os.environ["AIRFLOW_TEST_DB"], "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
                    "AIRFLOW__WEBSERVER__WEB_SERVER_PORT": str(port), "AIRFLOW__WEBSERVER__BASE_URL": self.url,
                    "AIRFLOW__API__AUTH_BACKENDS": "airflow.api.auth.backend.basic_auth"}
        self.airflow = subprocess.Popen([sys.executable, "-m", "airflow", "standalone"], env=env, start_new_session=True,
                                        stdout=(tmp / "airflow.log").open("w"), stderr=subprocess.STDOUT)
        self.token = None

    def ready(self):
        wait(lambda: len(self.api("GET", "/dags")["dags"]) == 5, 90, "Airflow to start")

    def write_dags(self):
        source = (REPO / "src/dbt_factory/templates/airflow_dag.py").read_text()
        example = 'factory_dag("dbt_factory", repo="your-name/your-dbt-project")'
        assert example in source
        lines = []
        for name, env, options in (("normal", {}, {}), ("crash_build", {"FACTORY_FAKE_CRASH": "build"}, {}),
                                   ("crash_test", {"FACTORY_FAKE_CRASH": "test"}, {}), ("poor", {}, {"max_usd": 0.4}),
                                   ("slow", {"FACTORY_FAKE_SLEEP": "60"}, {"retries": 0})):
            settings = {"project_dir": "analytics", "factory": FACTORY, "git_url": str(self.remote),
                        "github_api_url": f"http://127.0.0.1:{self.github.server_port}", **options, "env": {
                            **env, "FACTORY_FAKE_LOG": str(self.log(name)),
                            "FACTORY_FAKE_ANSWERS": str(REPO / "tests/project/factory/recordings")}}
            lines += [f'factory_dag("{name}", repo="me/shop", retry_delay=timedelta(seconds=1), **{settings!r})']
        (self.tmp / "dags").mkdir()
        (self.tmp / "dags/factory.py").write_text(source.replace(example, "\n".join(lines)))

    def log(self, dag):
        return self.tmp / f"{dag}.log"

    def sessions(self, dag):
        """What the fake `claude` saw."""
        return [json.loads(line) for line in self.log(dag).read_text().splitlines()] if self.log(dag).exists() else []

    def api(self, method, path, body=None):
        try:
            if AIRFLOW_2:
                login = base64.b64encode(f"admin:{self.password()}".encode()).decode()
                return request(method, f"{self.url}/api/v1{path}", body, f"Basic {login}")
            if not self.token:
                self.token = request("GET", f"{self.url}/auth/token")["access_token"]
            return request(method, f"{self.url}/api/v2{path}", body, f"Bearer {self.token}")
        except OSError as e:  # also while Airflow 2 has not made its user yet
            if isinstance(e, urllib.error.HTTPError) and e.code < 500 and e.code != 401:
                raise AssertionError(f"{method} {path}: {e.code} {e.read().decode()}")
            return {"dags": []}

    def password(self):
        """Airflow 2 makes one up for its admin user."""
        return (self.tmp / "airflow/standalone_admin_password.txt").read_text().strip()

    def start(self, dag, ticket, **conf):
        body = {"conf": {"ticket": ticket, **conf}, **({} if AIRFLOW_2 else {"logical_date": None})}
        return self.api("POST", f"/dags/{dag}/dagRuns", body)["dag_run_id"]

    def tasks(self, dag, run):
        return {t["task_id"]: t for t in self.api("GET", f"/dags/{dag}/dagRuns/{run}/taskInstances")["task_instances"]}

    def finish(self, dag, run):
        """Wait for the run, and return its state and those of its tasks."""
        state = wait(lambda: (s := self.api("GET", f"/dags/{dag}/dagRuns/{run}")["state"]) in ("success", "failed") and s,
                     180, f"{dag} {run}")
        return state, {k: t["state"] for k, t in self.tasks(dag, run).items()}

    def logs(self, dag, run):
        lines = [line for f in sorted((self.tmp / "airflow/logs").glob(f"dag_id={dag}/run_id={run}/**/*.log"))
                 for line in f.read_text().splitlines() if line]
        if AIRFLOW_2:
            return "\n".join(lines)
        return "\n".join(f"{(j := json.loads(line))['event']} {[e['exc_value'] for e in j.get('error_detail') or []] or ''}" for line in lines)

    def branches(self):
        return subprocess.run(["git", "branch", "--format=%(refname:short)"], cwd=self.remote, capture_output=True, text=True).stdout.split()


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def request(method, url, body=None, login=None):
    headers = {"Content-Type": "application/json", **({"Authorization": login} if login else {})}
    r = urllib.request.Request(url, method=method, headers=headers, data=json.dumps(body).encode() if body is not None else None)
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(r, timeout=30) as answer:
        return json.load(answer)


def wait(ready, seconds, what):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if found := ready():
            return found
        time.sleep(0.5)
    raise AssertionError(f"Waited {seconds} seconds for {what}")


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    w = World(tmp_path_factory.mktemp("world"))
    try:
        w.ready()
        yield w
    finally:
        os.killpg(w.airflow.pid, signal.SIGTERM)
        w.airflow.wait(30)


@pytest.fixture(autouse=True)
def no_open_pulls(world):
    world.pulls.clear()


def test_a_passed_ticket_becomes_a_pull_request(world):
    before = subprocess.run(["git", "rev-parse", "main"], cwd=world.remote, capture_output=True, text=True).stdout
    run = world.start("normal", "DATA-102", decision="Refunds are out of scope, says @dana")
    state, tasks = world.finish("normal", run)
    assert state == "success", world.logs("normal", run)
    assert tasks["ask"] == "skipped"
    pull, = world.pulls
    assert pull["base"] == "main" and pull["head"]["ref"] in world.branches()
    assert "fct_orders already exists and its output changes" in pull["body"] and "Refunds are out of scope" in pull["body"]
    assert "@dana" not in pull["body"] and "$0.75" in pull["body"]
    # Nothing is merged, and the branch holds the change and only that.
    assert subprocess.run(["git", "rev-parse", "main"], cwd=world.remote, capture_output=True, text=True).stdout == before
    files = subprocess.run(["git", "diff", "--name-only", "main", pull["head"]["ref"]], cwd=world.remote, capture_output=True, text=True).stdout
    assert files.split() and all(f.startswith("analytics/models/") for f in files.split()), files
    # Claude is signed in, and sees neither GitHub's token nor Airflow's settings.
    seen = world.sessions("normal")
    assert [s["step"] for s in seen] == ["plan", "build", "test"] and all(s["decided"] for s in seen)
    env = set(seen[0]["env"])
    assert "CLAUDE_CODE_OAUTH_TOKEN" in env and "ANTHROPIC_API_KEY" not in env
    assert not [k for k in env if k.startswith(("AIRFLOW", "GIT"))]
    assert "secret" not in world.logs("normal", run)

    # A second run of the same ticket stops before it costs anything.
    again = world.start("normal", "DATA-102")
    state, tasks = world.finish("normal", again)
    assert state == "failed" and tasks["check"] == "failed" and len(world.sessions("normal")) == 3
    assert f"already has an open pull request: {pull['html_url']}" in world.logs("normal", again)


@pytest.mark.parametrize("step, paid", [("build", ["plan", "build", "build", "test"]), ("test", ["plan", "build", "test", "test"])])
def test_a_retry_does_not_pay_twice(world, step, paid):
    dag = f"crash_{step}"
    run = world.start(dag, "DATA-102")
    state, _ = world.finish(dag, run)
    assert state == "success", world.logs(dag, run)
    assert world.tasks(dag, run)["work"]["try_number"] == 2
    assert [s["step"] for s in world.sessions(dag)] == paid
    # The session that was cut off counts for its full cap: 3 x 0.25 + 1.50.
    assert "$2.25" in world.pulls[0]["body"]


def test_the_budget_ends_a_run_without_a_retry(world):
    run = world.start("poor", "DATA-102")
    state, _ = world.finish("poor", run)
    assert state == "failed" and world.tasks("poor", run)["work"]["try_number"] == 1
    assert [s["cap"] for s in world.sessions("poor")] == ["0.4", "0.15"]  # the second may only use what is left
    assert "budget for this ticket ($0.40) is spent" in world.logs("poor", run)
    assert not world.pulls


@pytest.mark.skipif(not AIRFLOW_2, reason="Airflow 3 can wait for the answer")
def test_a_question_ends_the_run_and_links_to_the_next(world):
    run = world.start("normal", "DATA-103", replay=True, decision="First answer & more")
    state, tasks = world.finish("normal", run)
    assert state == "failed" and tasks["ask"] == "failed" and tasks["open_pull_request"] == "skipped", world.logs("normal", run)
    log = world.logs("normal", run)
    assert "DATA-103 needs your decision" in log and "personal data" in log
    link = urllib.parse.urlparse(re.search(r"http://\S+/dags/normal/trigger\?\S+", log).group(0))
    assert dict(urllib.parse.parse_qsl(link.query)) == {"ticket": "DATA-103", "decision": "First answer & more", "replay": "true"}
    # What the link promises: Airflow's own form, already filled in.
    user = http.cookiejar.CookieJar()
    web = urllib.request.build_opener(urllib.request.ProxyHandler({}), urllib.request.HTTPCookieProcessor(user))
    login = web.open(f"{world.url}/login/").read().decode()
    csrf = re.search(r'name="csrf_token"[^>]*value="([^"]+)"', login).group(1)
    web.open(f"{world.url}/login/", urllib.parse.urlencode({"username": "admin", "password": world.password(), "csrf_token": csrf}).encode())
    form = web.open(link.geturl()).read().decode()
    assert re.search(r'value="DATA-103"', form) and "First answer &amp; more" in form


@pytest.mark.skipif(AIRFLOW_2, reason="Airflow 2 cannot wait for an answer")
def test_a_question_waits_for_a_person(world):
    run = world.start("normal", "DATA-103", replay=True)
    question = wait(lambda: next(iter(world.api("GET", f"/dags/normal/dagRuns/{run}/hitlDetails")["hitl_details"]), None), 120, "a question")
    assert "DATA-103" in question["subject"] and question["body"].strip()
    # Like the form on the page, which on Airflow 3.1 also sends the DAG's own fields.
    form = {k: v["value"] for k, v in question["params"].items()}
    world.api("PATCH", f"/dags/normal/dagRuns/{run}/taskInstances/ask/-1/hitlDetails",
              {"chosen_options": ["Run again with my answer"], "params_input": {**form, "answer": "Use a hash, \"not\" the <address>"}})
    state, _ = world.finish("normal", run)
    assert state == "success", world.logs("normal", run)
    # The next run starts by itself, with the answer.
    follow = f"{run}__answered"
    assert world.api("GET", f"/dags/normal/dagRuns/{follow}")["conf"] == {
        "ticket": "DATA-103", "replay": True, "decision": "Use a hash, \"not\" the <address>"}
    wait(lambda: world.tasks("normal", follow)["work"]["state"] == "success", 120, "the second run")


def test_tickets_wait_their_turn_and_a_bad_ticket_is_not_retried(world):
    runs = [world.start("normal", t, replay=True) for t in ("DATA-101", "DATA-102", "DATA-999")]
    states = [world.finish("normal", r)[0] for r in runs]
    assert states == ["success", "success", "failed"]
    assert {p["title"].split(":")[0] for p in world.pulls} == {"DATA-101", "DATA-102"}
    a, b, bad = (world.tasks("normal", r)["work"] for r in runs)
    assert a["end_date"] <= b["start_date"] or b["end_date"] <= a["start_date"]
    assert bad["try_number"] == 1 and "No such ticket" in world.logs("normal", runs[2])


def test_stopping_the_task_stops_the_spending(world):
    run = world.start("slow", "DATA-102")
    wait(lambda: world.sessions("slow"), 120, "Claude to start")
    pid = world.sessions("slow")[0]["pid"]
    if AIRFLOW_2:
        world.api("PATCH", f"/dags/slow/dagRuns/{run}/taskInstances/work", {"dry_run": False, "new_state": "failed"})
    else:
        world.api("PATCH", f"/dags/slow/dagRuns/{run}/taskInstances/work", {"new_state": "failed"})
    wait(lambda: not Path(f"/proc/{pid}").exists(), 40, "Claude to stop")
