"""Questions about the data, on DuckDB. A stand-in answers for the model."""
import http.server
import json
import threading

import pytest
from test_factory import Factory

from dbt_factory import agent, ask, engines, util


@pytest.fixture
def project(tmp_path, monkeypatch):
    f = Factory(tmp_path)
    assert "All tests pass" in f.cli("watch")
    monkeypatch.chdir(f.root)
    for c in (engines.engine, util.project):
        c.cache_clear()
    yield f
    for c in (engines.engine, util.project):
        c.cache_clear()


def test_query_command(project):
    out = json.loads(project.cli("query", "select id, ordered_at from raw.orders order by id", "--rows", "2", "--json"))
    assert out["columns"] == ["id", "ordered_at"] and [r[0] for r in out["rows"]] == [1, 2] and out["truncated"] is True
    assert "(40 rows" in project.cli("query", "select * from main_marts.fct_orders")
    assert "error" in json.loads(project.cli("query", "select * from raw.nothing", "--json"))


@pytest.mark.parametrize("sql", ["delete from raw.orders", "create table raw.x as select 1", "copy raw.orders to 'x.csv'",
                                 "select * from read_csv('/etc/passwd')", "attach 'other.duckdb'"])
def test_query_can_only_read_the_tables(project, sql):
    with pytest.raises(util.Stop):
        ask.query(sql)
    assert ask.query("select count(*) from raw.orders")["rows"] == [[40]]


def test_slow_query_is_stopped(project):
    with pytest.raises(util.Stop, match="longer than 1 seconds"):
        ask.query("select count(*) from range(1000000000) a, range(1000000) b where a.range % 7 = b.range % 5", seconds=1)


def test_question_becomes_sql_that_is_checked_and_not_run(project, monkeypatch):
    prompts, answers = [], [{"sql": "select nothing from raw.orders", "note": "n"}, {"sql": "select count(*) from raw.orders;", "note": "All orders."}]

    def claude(step, text, work, budget):
        prompts.append(text)
        return answers.pop(0), 0.01

    monkeypatch.setattr(agent, "claude", claude)
    monkeypatch.setattr(ask, "query", lambda *a, **k: pytest.fail("it ran the query"))
    assert ask.ask("How many orders?") == {"sql": "select count(*) from raw.orders", "note": "All orders.", "cost_usd": 0.02, "estimate": {}}
    assert "raw.orders" in prompts[0] and "main_marts.fct_orders: One row per order" in prompts[0]
    assert "nothing" in prompts[1]
    # Names only: no value from any table.
    assert not [r[0] for r in engines.engine().query(ask.place(), "select email from raw.customers where email is not null")[1] if r[0] in prompts[0]]


def test_question_the_tables_cannot_answer(project, monkeypatch):
    monkeypatch.setattr(agent, "claude", lambda *a: ({"sql": "", "note": "There is no cost data."}, 0.01))
    assert ask.ask("What is our margin?") == {"sql": "", "note": "There is no cost data.", "cost_usd": 0.01}


@pytest.mark.parametrize("content, ok", [('Here you go: {"sql": "select 1 as a", "note": "one"}', True), ("no idea", False)])
def test_model_on_this_computer(project, monkeypatch, content, ok):
    seen = []

    class Model(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            seen.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            body = json.dumps({"choices": [{"message": {"content": content}}]}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    with pytest.raises(util.Stop, match="Set FACTORY_LOCAL_MODEL"):
        ask.ask("One?", local=True)
    with http.server.HTTPServer(("127.0.0.1", 0), Model) as s:
        threading.Thread(target=s.serve_forever, daemon=True).start()
        monkeypatch.setenv("FACTORY_LOCAL_MODEL", "tiny")
        monkeypatch.setenv("FACTORY_LOCAL_URL", f"http://127.0.0.1:{s.server_port}/v1")
        monkeypatch.setenv("no_proxy", "127.0.0.1")
        if ok:
            assert ask.ask("One?", local=True)["sql"] == "select 1 as a"
        else:
            with pytest.raises(util.Stop, match="in the form"):
                ask.ask("One?", local=True)
        s.shutdown()
    assert seen[0]["model"] == "tiny"
