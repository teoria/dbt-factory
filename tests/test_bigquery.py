"""The BigQuery engine against bigquery-emulator, an open source stand-in, so these tests need no Google account. They show
that dbt's SQL and the factory's are valid, not how the real service behaves: sign-in, rights, cost and time limits.

    GOTOOLCHAIN=go1.25.5 CGO_ENABLED=0 go install github.com/goccy/bigquery-emulator/cmd/bigquery-emulator@v0.8.1
"""
import http.server
import json
import os
import shutil
import threading
import zlib
from pathlib import Path

import pytest

pytest.importorskip("google.cloud.bigquery")
import bigquery_stand_in  # noqa: E402
from test_factory import MARTS, Factory, last_gate  # noqa: E402

from dbt_factory import engines, util  # noqa: E402

PROGRAM = shutil.which("bigquery-emulator") or shutil.which("bigquery-emulator", path=str(Path.home() / "go/bin"))
if not PROGRAM and not os.environ.get("BIGQUERY_TESTS"):  # the CI job for BigQuery sets it, so there a missing program is an error
    pytest.skip("bigquery-emulator is not installed", allow_module_level=True)
CSV = {"customers": {"id": "INT64", "first_name": "STRING", "email": "STRING", "region": "STRING", "created_at": "DATE"},
       "orders": {"id": "INT64", "customer_id": "INT64", "ordered_at": "DATE", "status": "STRING"},
       "payments": {"id": "INT64", "order_id": "INT64", "payment_method": "STRING", "status": "STRING", "amount_cents": "INT64"}}


@pytest.fixture
def server(tmp_path_factory):
    """An emulator for each test, because it needs more memory with every table it has seen, and a stand-in for Google's sign-in that gives everyone the same token."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from google.auth.credentials import AnonymousCredentials
    from google.cloud import bigquery

    class Tokens(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            body = b'{"access_token": "x", "expires_in": 3600, "token_type": "Bearer"}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    root = tmp_path_factory.mktemp("bq")
    tokens = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Tokens)
    threading.Thread(target=tokens.serve_forever, daemon=True).start()
    key = rsa.generate_private_key(65537, 2048).private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
    (root / "key.json").write_text(json.dumps({"type": "service_account", "project_id": "shop-test", "private_key_id": "1", "private_key": key,
                                               "client_email": "t@localhost", "token_uri": f"http://127.0.0.1:{tokens.server_port}/"}))
    emulator = bigquery_stand_in.Emulator(PROGRAM, "shop-test", root)
    try:
        fixed = bigquery_stand_in.start(emulator)
        url = f"http://127.0.0.1:{fixed.server_port}"
        client = bigquery.Client("shop-test", credentials=AnonymousCredentials(), client_options={"api_endpoint": url})
        for name in ("raw", "hr"):
            client.create_dataset(name)
        for t, cols in CSV.items():
            fields = [bigquery.SchemaField(c, d) for c, d in cols.items()]
            with open(Path(__file__).parent / f"project/raw_data/{t}.csv", "rb") as f:
                client.load_table_from_file(f, f"shop-test.raw.{t}", job_config=bigquery.LoadJobConfig(
                    schema=fields, source_format="CSV", skip_leading_rows=1)).result()
        client.query("create table hr.pay as select 'dana@example.com' as email").result()
        yield type("Server", (), {"url": url, "client": client, "key": str(root / "key.json")})
    finally:
        emulator.stop()
        tokens.shutdown()


@pytest.fixture
def factory(server, tmp_path, monkeypatch, request):
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", server.key)
    for k in ("no_proxy", "NO_PROXY"):
        monkeypatch.setenv(k, "127.0.0.1")
    f = Factory(tmp_path / "project")
    f.prefix = "t" + str(zlib.crc32(request.node.name.encode()))
    policy = f.root / "factory/policy.yml"
    policy.write_text(policy.read_text() + f"""
engine:
  type: bigquery
  project: shop-test
  location: US
  raw_schema: raw
  schema_prefix: {f.prefix}
  api_endpoint: {server.url}
""")
    for path, changes in {".sqlfluff": {"duckdb": "bigquery"},
                          # The emulator does not round a float that is cast to a numeric. BigQuery does.
                          "models/staging/stg_payments.sql": {"/ 100.0": "/ numeric '100'"},
                          # A numeric with 2 decimals has at most 31 digits.
                          "factory/recordings/DATA-102/test-1.json": {"decimal(38,2)": "numeric(31,2)"},
                          # BigQuery has no `filter`.
                          "factory/tickets/DATA-102.yml": {
                              "sum(p.amount_cents) filter (where p.status = 'success')": "sum(if(p.status = 'success', p.amount_cents, 0))"}}.items():
        text = (f.root / path).read_text()
        for old, new in changes.items():
            assert old in text
            text = text.replace(old, new)
        (f.root / path).write_text(text)
    f.commit("use BigQuery")
    f.datasets = lambda: sorted(d.dataset_id for d in server.client.list_datasets() if d.dataset_id.startswith(f.prefix))
    return f


@pytest.fixture
def db(factory, monkeypatch):
    monkeypatch.chdir(factory.root)
    for f in (engines.engine, util.project):
        f.cache_clear()
    yield engines.engine()
    for f in (engines.engine, util.project):
        f.cache_clear()


def test_ticket_goes_from_plan_to_production(factory):
    out, run = factory.run("DATA-102")
    assert run["status"] == "awaiting_approval", out
    assert [(d["rows_after"], d["rows_changed"]) for d in run["diff"]] == [(40, 8)]
    assert factory.datasets() == []
    assert "production build passed" in factory.cli("approve", "DATA-102", "--by", "Dana")
    assert factory.datasets() == [f"{factory.prefix}__shop__prod_marts", f"{factory.prefix}__shop__prod_staging"]


def test_check_command(factory):
    out = factory.cli("check")
    assert "raw.*: 3 tables" in out and "Ready to run tickets" in out, out
    assert factory.datasets() == []


def test_model_cannot_read_outside_the_build(factory):
    factory.fake_agent("DATA-102", {MARTS + "fct_orders.sql": "select\n    1 as order_id,\n    email\nfrom hr.pay\n"}, keep_recording=True)
    out, run = factory.run("DATA-102")
    assert run["status"] == "blocked" and "reads hr.pay" in last_gate(run)["detail"], out


def test_email_under_another_name_is_found(factory):
    factory.fake_agent("DATA-102", {MARTS + "fct_orders.sql": lambda s: s.replace(
        "select\n    orders.order_id,", "select\n    orders.order_id,\n    'dana@example.com' as handle,")}, keep_recording=True)
    out, run = factory.run("DATA-102")
    assert last_gate(run)["name"] == "Personal data" and "handle: the values look like" in last_gate(run)["detail"], out


@pytest.mark.parametrize("sql", [
    "select * from hr.pay",
    "select * from `hr.pay`",
    "select * from `other-project`.raw.orders",
    "select * from orders",
    "select * from raw.INFORMATION_SCHEMA.TABLES",
    "select * from `region-us`.INFORMATION_SCHEMA.JOBS",
    "select * from external_query('c', 'select 1')",
    "select * from ml.predict(model raw.m, table raw.orders)",
    "select ai.generate('x')",
    "select hr.leak(1)",
    "select * from appends(table raw.orders, null)",
    "select 1; select 2",
    "delete from raw.orders where true",
    "create table raw.x as select 1 as a",
    "export data options(uri='gs://b/*') as select 1",
    "execute immediate 'select 1'",
])
def test_queries_cannot_leave_the_build(db, sql):
    with pytest.raises(db.Error):
        db.translate(util.project().state / "runs/DATA-1/base", sql)


def test_a_query_stays_as_it_was_written(db):
    """Only the names of the tables change. A lost `(10, 2)` would let a check pass that should not."""
    out = util.project().state / "runs/DATA-1/base"
    marts = f"`{db.space(out)}_marts`"
    for sql, becomes in (
            ("select 'é😀 main_marts.x', cast(a as numeric(10, 2)) from main_marts.x", f"select 'é😀 main_marts.x', cast(a as numeric(10, 2)) from {marts}.x"),
            ("select main_marts.x.a from `main_marts`.x -- main_marts\n;", f"select {marts}.x.a from {marts}.x -- main_marts"),
            ("select 1 from `main_marts.x` as y", f"select 1 from {marts}.`x` as y"),
            ("select 1 from `shop-test`.main_marts.x", f"select 1 from `shop-test`.{marts}.x"),
            ("select 1 from `shop-test.main_marts.x`", f"select 1 from {marts}.`x`"),
            ("with raw as (select 1 as a) select raw.a from raw", "with raw as (select 1 as a) select raw.a from raw")):
        assert db.translate(out, sql).rstrip() == becomes


def test_the_dry_run_is_a_second_fence(db):
    """For SQL that the first check lets through."""
    out = util.project().state / "runs/DATA-1/base"

    def says(kind, *tables):
        refs = [type("T", (), dict(zip(("project", "dataset_id", "table_id"), t))) for t in tables]
        db.client.query = lambda sql, job_config: type("J", (), {"statement_type": kind, "referenced_tables": refs})

    says("SELECT", ("shop-test", "raw", "orders"), ("shop-test", db.space(out) + "_marts", "x"))
    db.tried(out, "")
    for bad in (("DELETE",), ("SCRIPT",), ("SELECT", ("shop-test", "hr", "pay")), ("SELECT", ("other", "raw", "orders"))):
        says(*bad)
        with pytest.raises(engines.Refused):
            db.tried(out, "")


def test_limits_reach_every_query(db):
    db.max_gb = 2
    config = db.job(seconds=30)
    assert (config.maximum_bytes_billed, int(config.job_timeout_ms), config.use_legacy_sql) == (2 * 10**9, 30000, False)
    assert db.profile(util.project().state / "prod")["maximum_bytes_billed"] == 2 * 10**9


def test_questions(db):
    from dbt_factory import ask
    assert ask.estimate("select id from raw.orders")["tables"] == ["raw.orders"]
    got = ask.query("select id from raw.orders order by id desc", rows=3)
    assert got["rows"] == [[40], [39], [38]] and got["truncated"]
    with pytest.raises(util.Stop, match="not part of this build"):
        ask.query("select * from hr.pay")


def test_text_is_searched_inside_records(db):
    out = util.project().state / "runs/DATA-1/base"
    for value, dtype, found in (("struct('dana@example.com' as a)", "STRUCT<a STRING>", 1), ("['x', 'dana@example.com']", "ARRAY<STRING>", 1),
                                ("'it\\'s fine'", "STRING", 0), ("'Dana@Example.com'", "STRING", 1)):
        where = db.matches(db.as_text("v", dtype), r"[^@\s']+@[^@\s]+\.[a-z]{2,}")
        assert len(db.query(out, f"select 1 from (select {value} as v) as t where {where}")[1]) == found, value


def test_sample_data_is_loaded_once(db, tmp_path):
    db.c["raw_schema"] = db.c["schema_prefix"] + "_raw"
    folder = util.project().root / "raw_data"
    assert "created" in list(db.load_raw(folder, tmp_path))[0]
    assert all(line.startswith("kept") for line in db.load_raw(folder, tmp_path))
    assert db.query(util.project().state / "prod", "select count(*) from raw.orders")[1] == [(40,)]
    assert ("raw", "orders", "ordered_at", "DATE") in db.columns(util.project().state / "prod")


@pytest.mark.parametrize("setting, message", [
    ("raw_schema: nothing", "no tables in shop-test.nothing"), ("project: Bad_Name", "id of a Google Cloud project"),
    ("max_gb_per_query: 0", "above 0"), ("sample: {rows: 3}", "only works with Postgres"),
])
def test_bad_settings_stop_with_a_reason(factory, setting, message):
    policy = factory.root / "factory/policy.yml"
    lines = [line for line in policy.read_text().splitlines() if not line.startswith(f"  {setting.split(':')[0]}:")]
    policy.write_text("\n".join([*lines, f"  {setting}", ""]))
    assert message in factory.cli("check")
