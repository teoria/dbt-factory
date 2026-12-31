"""The Postgres engine on a real server, which these tests start and remove. Its programs come with Ubuntu's `postgresql`."""
import json
import os
import shutil
import socket
import subprocess
import zlib
from pathlib import Path

import pytest

pytest.importorskip("psycopg2")
from test_factory import MARTS, Factory, last_gate  # noqa: E402

from dbt_factory import engines, util  # noqa: E402
from dbt_factory.postgres import Postgres  # noqa: E402

PROGRAMS = sorted(Path("/usr/lib/postgresql").glob("*/bin"), key=lambda p: int(p.parent.name))
if not PROGRAMS and not os.environ.get("CI"):  # in CI a missing server is an error, not a reason to skip
    pytest.skip("Postgres is not installed", allow_module_level=True)
# Only digits, which YAML would read as a number. The server really asks for it.
PASSWORD = "0123456"
CSV = {"customers": "id int, first_name text, email text, region text, created_at date",
       "orders": "id int, customer_id int, ordered_at date, status text",
       "payments": "id int, order_id int, payment_method text, status text, amount_cents int"}


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    """A server for this test process, with a role that owns nothing and can read only the raw schema."""
    root = tmp_path_factory.mktemp("pg")
    as_user = []
    if os.geteuid() == 0:  # Postgres refuses to run as root
        as_user = ["runuser", "-u", "postgres", "--"]
        shutil.chown(root, "postgres")
        for p in root.parents:
            if p != Path("/") and not p.stat().st_mode & 1:
                p.chmod(p.stat().st_mode | 0o011)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = str(s.getsockname()[1])

    def pg(program, *args, **kw):
        return subprocess.run([*as_user, str(PROGRAMS[-1] / program), *args], cwd="/", check=True, capture_output=True, text=True, **kw)

    (root / "password").write_text(PASSWORD)
    pg("initdb", "-D", str(root / "data"), "-U", "admin", "-A", "scram-sha-256", f"--pwfile={root / 'password'}")
    with open(root / "log", "w") as log:
        subprocess.run([*as_user, str(PROGRAMS[-1] / "pg_ctl"), "-D", str(root / "data"), "-w", "start", "-o",
                        f"-p {port} -c listen_addresses=127.0.0.1 -c unix_socket_directories='' -c fsync=off"],
                       cwd="/", check=True, stdout=log, stderr=log)

    def sql(text, db="shop"):
        return pg("psql", "-h", "127.0.0.1", "-p", port, "-U", "admin", "-d", db, "-v", "ON_ERROR_STOP=1", "-Atq",
                  input=text, env={**os.environ, "PGPASSWORD": PASSWORD}).stdout.split()

    sql(f"create role factory login password '{PASSWORD}'; create role writer login password '{PASSWORD}'; create database shop", "postgres")
    sql("grant create on database shop to factory, writer; create schema raw; create schema hr;"
        "create table hr.pay as select 'dana@example.com' as email;"
        "grant usage on schema raw to factory; alter default privileges in schema raw grant select on tables to factory;"
        "alter schema raw owner to writer;" +
        "".join(f"create table raw.{t} ({c});" for t, c in CSV.items()))
    for t in CSV:
        text = (Path(__file__).parent / f"project/raw_data/{t}.csv").read_text()
        sql(f"copy raw.{t} from stdin with (format csv, header);\n{text}\\.\n")
    try:
        yield type("Server", (), {"port": int(port), "sql": staticmethod(sql)})
    finally:
        pg("pg_ctl", "-D", str(root / "data"), "-m", "immediate", "stop")


@pytest.fixture
def factory(server, tmp_path, monkeypatch, request):
    monkeypatch.setenv("FACTORY_DB_PASSWORD", PASSWORD)
    f = Factory(tmp_path / "project")
    policy = f.root / "factory/policy.yml"
    # A prefix of its own, because the tests share the server.
    f.prefix = "t" + str(zlib.crc32(request.node.name.encode()))
    policy.write_text(policy.read_text() + f"""
engine:
  type: postgres
  host: 127.0.0.1
  port: {server.port}
  database: shop
  user: factory
  raw_schema: raw
  schema_prefix: {f.prefix}
""")
    lint = f.root / ".sqlfluff"
    lint.write_text(lint.read_text().replace("duckdb", "postgres"))
    # dbt compares numbers as text on Postgres, so 25.5 is not 25.50. YAML drops the last zero.
    patch = f.root / "factory/recordings/DATA-102/build-1.patch"
    text = patch.read_text()
    for n in ("25.50", "15.25", "0"):
        text = text.replace(f"amount: {n}}}\n", f"amount: '{n}'}}\n")
    patch.write_text(text)
    f.commit("use Postgres")
    f.schemas = lambda: [s for s in server.sql("select nspname from pg_namespace order by 1") if s.startswith(f.prefix)]
    return f


@pytest.fixture
def db(factory, monkeypatch):
    """The engine of that project, in this process."""
    monkeypatch.chdir(factory.root)
    for f in (engines.engine, util.project):
        f.cache_clear()
    yield engines.engine()
    for f in (engines.engine, util.project):
        f.cache_clear()


def test_ticket_goes_from_plan_to_production(factory):
    out, run = factory.run("DATA-102")
    assert run["status"] == "awaiting_approval", out
    assert len(run["rounds"][-1]["gates"]) == 8 and all(g["passed"] for g in run["rounds"][-1]["gates"])
    assert [(d["rows_after"], d["rows_changed"]) for d in run["diff"]] == [(40, 8)]
    assert factory.schemas() == []
    assert "production build passed" in factory.cli("approve", "DATA-102", "--by", "Dana")
    assert factory.schemas() == [f"{factory.prefix}__shop__prod_marts", f"{factory.prefix}__shop__prod_staging"]
    # The password must not be in any file the run left behind.
    assert not [f for f in (factory.root / ".factory").rglob("*") if f.is_file() and PASSWORD.encode() in f.read_bytes()]


def test_check_command(factory):
    out = factory.cli("check")
    assert "raw.*: 3 tables" in out and "Ready to run tickets" in out
    assert factory.schemas() == []


def test_password_file(factory, server, tmp_path, monkeypatch):
    monkeypatch.delenv("FACTORY_DB_PASSWORD")
    monkeypatch.setenv("HOME", str(tmp_path))
    assert "Cannot connect to Postgres" in factory.cli("check")
    (tmp_path / ".pgpass").write_text(f"127.0.0.1:{server.port}:shop:factory:{PASSWORD}\n")
    (tmp_path / ".pgpass").chmod(0o600)
    assert "Ready to run tickets" in factory.cli("check")


@pytest.mark.parametrize("setting, value, message", [
    ("user", "admin", "can read the whole server"),
    ("raw_schema", "nothing", "no tables that factory can read in nothing"),
    ("raw_schema", "hr", "no tables that factory can read in hr"),
    ("host", "127.0.0.2", "Cannot connect to Postgres"),
    ("password", "x", "Do not write the password"),
    ("schema_prefix", "Bad-Name", "may only hold lowercase"),
])
def test_bad_settings_stop_with_a_reason(factory, setting, value, message):
    import re
    policy = factory.root / "factory/policy.yml"
    text, found = re.subn(rf"(?m)^  {setting}: .*$", f"  {setting}: {value}", policy.read_text())
    policy.write_text(text if found else text + f"  {setting}: {value}\n")
    assert message in factory.cli("check")


@pytest.mark.parametrize("sql, gate, message", [
    ("select\n    1 as order_id,\n    email\nfrom hr.pay", "dbt build", "reads hr.pay"),
    ("select\n    1 as order_id,\n    query_to_xml('select * from hr.pay', true, true, '') as x", "dbt build", "query_to_xml is not allowed"),
])
def test_model_cannot_read_outside_the_build(factory, sql, gate, message):
    factory.fake_agent("DATA-102", {MARTS + "fct_orders.sql": sql + "\n"}, keep_recording=True)
    out, run = factory.run("DATA-102")
    assert run["status"] == "blocked" and last_gate(run)["name"] == gate, out
    assert message in json.dumps(run), out


def test_email_under_another_name_is_found(factory):
    """Postgres calls the type `text`, which the check used to skip."""
    factory.fake_agent("DATA-102", {MARTS + "fct_orders.sql": lambda s: s.replace(
        "select\n    orders.order_id,", "select\n    orders.order_id,\n    'dana@example.com' as handle,")}, keep_recording=True)
    out, run = factory.run("DATA-102")
    assert last_gate(run)["name"] == "Personal data", out
    assert "handle: the values look like personal data" in json.dumps(run), out


def test_own_schema_names_are_stopped_before_anything_is_written(factory, server):
    (factory.root / "macros").mkdir()
    (factory.root / "macros/schema.sql").write_text(
        "{% macro generate_schema_name(name, node) %}{{ name or 'reporting' }}{% endmacro %}\n")
    factory.commit("schema names")
    out = factory.cli("check")
    assert "Nothing was built" in out, out
    assert not {"staging", "marts", "reporting"} & set(server.sql("select nspname from pg_namespace"))


def test_long_names_stay_apart(db):
    """Postgres cuts names after 63 characters, without a word."""
    state = util.project().state
    names = [db.space(state / f"runs/INC-2026-12-31-not_null_fct_orders_customer_region_{n}/{b}")
             for n in ("a", "b") for b in ("base", "round-1", "usual-base")]
    assert len(set(names)) == 6 and max(map(len, names)) <= 63 - len("_staging")
    assert db.owned(state / "runs/INC-2026-12-31-not_null_fct_orders_customer_region_a", names[0] + "_marts")
    assert not db.owned(state / "runs/INC-2026-12-31-not_null_fct_orders_customer_region_b", names[0] + "_marts")


def test_projects_with_the_same_prefix_stay_apart(db, monkeypatch):
    out = util.project().state / "runs/DATA-1/base"
    mine = db.space(out)
    monkeypatch.setattr("dbt_factory.engines.project", lambda: type("P", (), {"state": util.project().state, "name": "other"}))
    assert not db.owned(out, mine) and not db.owned(out.parent, mine + "_marts")


@pytest.mark.parametrize("sql", [
    "select * from hr.pay",
    "select * from other.raw.orders",
    "select * from orders",
    "select * from information_schema.tables",
    "select * from raw.orders for update",
    "with x as (delete from raw.orders returning *) select * from x",
    "select * into raw.y from raw.orders",
    "select 1; select 2",
    "copy raw.orders to program 'x'",
    "select table_to_xml('hr.pay', true, true, '')",
    "select * from dblink('dbname=shop', 'select 1') as t(a int)",
    "select pg_catalog.pg_read_file('/etc/passwd')",
    "select pg_read_file('/etc/passwd')",
    "select hr.leak()",
    "select pg_sleep(60)",
    "select set_config('statement_timeout', '0', false)",
    "select lo_import('/etc/passwd')",
    "select nextval('raw.s')",
])
def test_queries_cannot_leave_the_build(db, sql):
    with pytest.raises(db.Error):
        db.translate(util.project().state / "runs/DATA-1/base", sql)


def test_the_server_refuses_writes_and_slow_queries(db, monkeypatch):
    """The second fence, for SQL the first one lets through."""
    with pytest.raises(db.Error, match="read-only"):
        db.run("create table raw.x (a int)")
    monkeypatch.setattr("dbt_factory.postgres.policy", lambda: {"dbt_timeout_seconds": 0.2})
    with pytest.raises(db.Error, match="statement timeout"):
        db.run("select pg_sleep(5)")


def test_changed_raw_data_is_noticed_when_the_role_can_write(db, server):
    out = util.project().state / "runs/DATA-1/base"
    assert db.raw_state(out) == {}  # it can only read
    writer = Postgres({**db.c, "user": "writer"})
    server.sql("create schema if not exists own authorization writer; create table own.t (a text); alter table own.t owner to writer; insert into own.t values ('a')")
    writer.c["raw_schema"] = "own"
    before = writer.raw_state(out)
    server.sql("update own.t set a = 'b'")
    assert list(before) == ["raw.t"] and writer.raw_state(out) != before


def test_sample_data_is_loaded_once(db, tmp_path):
    db.c["raw_schema"] = db.c["schema_prefix"] + "_raw"
    folder = util.project().root / "raw_data"
    assert "created" in list(db.load_raw(folder, tmp_path))[0]
    assert all(line.startswith("kept") for line in db.load_raw(folder, tmp_path))
    out = util.project().state / "runs/DATA-1/base"
    assert db.query(out, "select count(*) from raw.orders")[1] == [(40,)]
    assert ("raw", "orders", "ordered_at", "date") in db.columns(out)


@pytest.mark.parametrize("dtype, skipped", [
    ("integer", True), ("numeric(12,2)", True), ("timestamp without time zone", True), ("double precision", True),
    ("NUMBER(38,0)", False), ("text", False), ("character varying(20)", False), ("jsonb", False), ("text[]", False),
    ("integer[]", False), ("citext", False), ("STRUCT<a int64>", False), ("date_label", False),
])
def test_only_types_that_cannot_hold_text_are_skipped(dtype, skipped):
    from dbt_factory.gates import NO_TEXT
    assert bool(NO_TEXT.fullmatch(dtype)) is skipped


def test_a_built_table_that_cannot_be_found_stops_the_run(db):
    from dbt_factory import gates
    out = util.project().state / "runs/DATA-1/base"
    out.mkdir(parents=True)
    node = {"unique_id": "model.shop.x", "schema": "main_marts", "alias": "x", "name": "x"}
    assert gates.table(out, node) is None
    (out / "built.json").write_text('{"model.shop.x": "success"}')
    with pytest.raises(util.Stop, match="cannot find it"):
        gates.table(out, node)


def test_questions(factory, db, server):
    from dbt_factory import ask
    assert "production build passed" in factory.cli("run", "DATA-102", "--agent", "replay") + factory.cli("approve", "DATA-102", "--by", "Dana")
    assert {"raw.orders", "main_marts.fct_orders"} <= {t["table"] for t in ask.tables()}
    found = ask.estimate("select * from raw.orders as o join main_marts.fct_orders as f on f.order_id = o.id")
    assert found["tables"] == ["main_marts.fct_orders", "raw.orders"] and found["mb"] >= 0
    got = ask.query("select id from raw.orders order by id desc", rows=3)
    assert got["rows"] == [[40], [39], [38]] and got["truncated"]
    assert not ask.query("select id from raw.orders order by id limit 2", rows=3)["truncated"]
    assert len(ask.query("select id from raw.orders limit 5 + 5", rows=3)["rows"]) == 3
    with pytest.raises(util.Stop, match="not part of this build"):
        ask.query("select * from hr.pay")
    with pytest.raises(util.Stop, match="statement timeout"):
        ask.query("select count(*) from " + ", ".join(f"raw.orders as t{n}" for n in range(7)), seconds=1)


def test_questions_can_use_a_role_of_their_own(db, server, monkeypatch):
    from dbt_factory import ask
    role = db.c["schema_prefix"] + "_reader"
    server.sql(f"create role {role} login password 'other'; grant usage on schema raw to {role}; grant select on raw.orders to {role}")
    db.c["query_user"] = role
    monkeypatch.setenv("FACTORY_DB_QUERY_PASSWORD", "other")
    assert ask.query("select current_user, count(*) from raw.orders")["rows"] == [[role, 40]]
    with pytest.raises(util.Stop, match="permission denied"):
        ask.query("select * from raw.customers")
