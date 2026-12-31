"""The Snowflake engine against fakesnow, an open source stand-in, so these tests need no Snowflake account. They show that
dbt's SQL and the factory's are valid, not how the real service behaves: sign-in, roles, cost and time limits."""
import zlib
from pathlib import Path

import pytest

pytest.importorskip("snowflake.connector")
import snowflake.connector  # noqa: E402
import snowflake_stand_in  # noqa: E402
from test_factory import MARTS, Factory, last_gate  # noqa: E402

from dbt_factory import ask, engines, util  # noqa: E402

PASSWORD = "not-a-real-password"
CSV = {"customers": "id int, first_name text, email text, region text, created_at date",
       "orders": "id int, customer_id int, ordered_at date, status text",
       "payments": "id int, order_id int, payment_method text, status text, amount_cents int"}


@pytest.fixture(scope="module")
def server():
    app, port = snowflake_stand_in.start()
    con = snowflake.connector.connect(account="fakesnow", user="admin", password="x", host="127.0.0.1", port=port, protocol="http",
                                      database="SHOP", schema="PUBLIC")

    def sql(text):
        return con.cursor().execute(text).fetchall()

    for text in ("create schema raw", "create schema hr", "create table hr.pay as select 'dana@example.com' as email"):
        sql(text)
    for t, cols in CSV.items():
        sql(f"create table raw.{t} ({cols})")
        rows = (Path(__file__).parent / f"project/raw_data/{t}.csv").read_text().splitlines()[1:]
        values = ["(" + ", ".join(f"'{v}'" if v else "null" for v in r.split(",")) + ")" for r in rows]
        sql(f"insert into raw.{t} values {', '.join(values)}")
    yield type("Server", (), {"port": port, "sql": staticmethod(sql)})
    con.close()
    app.should_exit = True


@pytest.fixture
def factory(server, tmp_path, monkeypatch, request):
    monkeypatch.setenv("FACTORY_DB_PASSWORD", PASSWORD)
    for k in ("no_proxy", "NO_PROXY"):
        monkeypatch.setenv(k, "127.0.0.1")
    f = Factory(tmp_path / "project")
    f.prefix = "t" + str(zlib.crc32(request.node.name.encode()))
    policy = f.root / "factory/policy.yml"
    policy.write_text(policy.read_text() + f"""
engine:
  type: snowflake
  account: fakesnow
  host: 127.0.0.1
  port: {server.port}
  protocol: http
  user: factory
  role: factory
  warehouse: small
  database: shop
  raw_schema: raw
  schema_prefix: {f.prefix}
""")
    for path, changes in {".sqlfluff": {"duckdb": "snowflake"},
                          # Snowflake has no `filter`.
                          "factory/tickets/DATA-102.yml": {
                              "sum(p.amount_cents) filter (where p.status = 'success')": "sum(iff(p.status = 'success', p.amount_cents, 0))"}}.items():
        text = (f.root / path).read_text()
        for old, new in changes.items():
            assert old in text
            text = text.replace(old, new)
        (f.root / path).write_text(text)
    f.commit("use Snowflake")
    f.schemas = lambda: [s.lower() for s, in server.sql("select schema_name from information_schema.schemata order by 1")
                         if s.lower().startswith(f.prefix)]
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
    assert factory.schemas() == []
    assert "production build passed" in factory.cli("approve", "DATA-102", "--by", "Dana")
    # fakesnow also makes the schema that a connection names, which has no tables. Snowflake does not.
    assert factory.schemas() == [f"{factory.prefix}__shop__prod{end}" for end in ("", "_marts", "_staging")]
    # The password must not be in any file the run left behind.
    assert not [f for f in (factory.root / ".factory").rglob("*") if f.is_file() and PASSWORD.encode() in f.read_bytes()]


def test_check_command(factory):
    out = factory.cli("check")
    assert "raw.*: 3 tables" in out and "Ready to run tickets" in out, out
    assert factory.schemas() == []


@pytest.mark.parametrize("table", ["hr.pay", '"raw".orders'])
def test_model_cannot_read_outside_the_build(factory, table):
    """`"raw"` in quotes is not the schema RAW, but another one."""
    factory.fake_agent("DATA-102", {MARTS + "fct_orders.sql": f"select\n    1 as order_id,\n    'x' as note\nfrom {table}\n"}, keep_recording=True)
    out, run = factory.run("DATA-102")
    assert run["status"] == "blocked" and f"reads {table}" in last_gate(run)["detail"], out


def test_email_under_another_name_is_found(factory):
    factory.fake_agent("DATA-102", {MARTS + "fct_orders.sql": lambda s: s.replace(
        "select\n    orders.order_id,", "select\n    orders.order_id,\n    'dana@example.com' as handle,")}, keep_recording=True)
    out, run = factory.run("DATA-102")
    assert last_gate(run)["name"] == "Personal data" and "handle: the values look like" in last_gate(run)["detail"], out


@pytest.mark.parametrize("sql", [
    "select * from hr.pay",
    "select * from other.raw.orders",
    'select * from "shop".raw.orders',
    "select * from orders",
    "select * from information_schema.tables",
    "select * from snowflake.account_usage.query_history",
    "select * from identifier('hr.pay')",
    "select * from table('hr.pay')",
    "select * from table(result_scan(last_query_id()))",
    "select * from table(information_schema.query_history())",
    "select * from @stage/file.csv",
    "select $1 from '@stage/file.csv'",
    "select system$cancel_all_queries(1)",
    "select get_ddl('table', 'hr.pay')",
    "select snowflake.cortex.complete('m', 'x')",
    "select ai_complete('m', 'x')",
    "select hr.leak(1)",
    "select 1; select 2",
    "delete from raw.orders",
    "create table raw.x as select 1 as a",
    "copy into @stage from raw.orders",
    "call hr.leak()",
    "execute immediate 'select 1'",
    "use role accountadmin",
])
def test_queries_cannot_leave_the_build(db, sql):
    with pytest.raises(db.Error):
        db.translate(util.project().state / "runs/DATA-1/base", sql)


def test_names_are_found_whatever_their_case(db):
    out = util.project().state / "prod"
    for name in ("raw.orders", "RAW.ORDERS", "shop.raw.orders", 'SHOP.Raw."ORDERS"'):
        assert db.query(out, f"select count(*) as n from {name}") == (["n"], [(40,)])
    assert (db.shown("ORDERS"), db.shown("orders"), db.shown("My Table")) == ("orders", '"orders"', '"My Table"')
    assert (db.quote("orders"), db.quote('"orders"'), db.quote("My Table")) == ('"ORDERS"', '"orders"', '"My Table"')


def test_questions(db):
    assert ask.estimate("select id from raw.orders") == {"tables": ["raw.orders"], "mb": 2.5}
    got = ask.query("select id from raw.orders order by id desc", rows=3)
    assert got["columns"] == ["id"] and got["rows"] == [[40], [39], [38]] and got["truncated"]
    with pytest.raises(util.Stop, match="not part of this build"):
        ask.query("select * from hr.pay")


def test_text_is_searched_in_every_type(db):
    out = util.project().state / "prod"
    for value, dtype, found in (("parse_json('{\"a\": \"dana@example.com\"}')", "VARIANT", 1), ("array_construct('x', 'dana@example.com')", "ARRAY", 1),
                                ("'Dana@Example.com'", "TEXT", 1), ("'it''s fine'", "TEXT", 0)):
        where = db.matches(db.as_text("v", dtype), r"[^@\s']+@[^@\s]+\.[a-z]{2,}")
        assert len(db.query(out, f"select 1 as a from (select {value} as v) as t where {where}")[1]) == found, value


def test_a_change_to_raw_data_is_seen(db, server):
    db.c["raw_schema"] = db.c["schema_prefix"] + "_raw"
    folder, out = util.project().root / "raw_data", util.project().state / "prod"
    assert "created" in list(db.load_raw(folder, None))[0]
    assert all(line.startswith("kept") for line in db.load_raw(folder, None))
    assert db.query(out, "select count(*) as n from raw.orders")[1] == [(40,)]
    assert ("raw", "orders", "ordered_at", "DATE") in db.columns(out)
    before = db.raw_state(out)
    assert set(before) == {"raw.customers", "raw.orders", "raw.payments"}
    server.sql(f"insert into {db.c['raw_schema']}.orders (id) values (99)")
    assert [k for k, v in db.raw_state(out).items() if v != before[k]] == ["raw.orders"]


@pytest.mark.parametrize("role, others, message", [("ACCOUNTADMIN", "", "can do too much"), (None, "", "can do too much"),
                                                   ("FACTORY", "ALL", "default_secondary_roles")])
def test_a_role_that_is_no_fence_is_refused(db, monkeypatch, role, others, message):
    monkeypatch.setattr(db, "roles", lambda: (role, others))
    with pytest.raises(util.Stop, match=message):
        db.prepare(util.project().state / "runs/DATA-1/base", None)


@pytest.mark.parametrize("answer, others", [('{"roles":"R1,R2","value":"ALL"}', "R1,R2"), ('{"roles":"","value":"ALL"}', "ALL"),
                                            ('{"roles":"R1","value":"R1"}', "R1"), ('{"roles":"","value":""}', ""), (None, "")])
def test_secondary_roles_are_understood(db, monkeypatch, answer, others):
    monkeypatch.setattr(db, "run", lambda sql: (["a", "b"], [("FACTORY", answer)]))
    assert db.roles() == ("FACTORY", others)


def test_sign_in_with_a_key(db, factory, monkeypatch, tmp_path):
    monkeypatch.delenv("FACTORY_DB_PASSWORD")
    monkeypatch.setenv("FACTORY_DB_KEY_PASSPHRASE", "secret")
    db.c["private_key_path"] = str(tmp_path / "key.p8")
    asked = {}
    monkeypatch.setattr(db.connector, "connect", lambda **kw: asked.update(kw) or type("Connection", (), {"close": lambda: None}))
    db.connection(7)
    assert asked["private_key_file"] == str(tmp_path / "key.p8") and asked["private_key_file_pwd"] == "secret" and "password" not in asked
    assert asked["session_parameters"]["STATEMENT_TIMEOUT_IN_SECONDS"] == 7 and asked["role"] == "factory"
    profile = db.profile(util.project().state / "prod")
    assert profile["private_key_path"] == str(tmp_path / "key.p8") and "secret" not in str(profile)
    assert db.env() == {"DBT_ENV_SECRET_FACTORY_KEY": "secret"}


@pytest.mark.parametrize("setting, message", [
    ("raw_schema: nothing", "no tables that FACTORY can read in nothing"), ("password: x", "agents can read it"),
    ("private_key_path: key.p8", "outside the project"), ("warehouse: a b", "engine.warehouse may only hold"),
    ("sample: {rows: 3}", "only works with Postgres"), ("role: ", "needs: role"),
])
def test_bad_settings_stop_with_a_reason(factory, setting, message):
    policy = factory.root / "factory/policy.yml"
    lines = [line for line in policy.read_text().splitlines() if not line.startswith(f"  {setting.split(':')[0]}:")]
    policy.write_text("\n".join([*lines, f"  {setting}", ""]))
    assert message in factory.cli("check")
