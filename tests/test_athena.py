"""The parts of the Athena engine that need no AWS account: which tables a query may reach, and under which name."""
from pathlib import Path

import pytest

pytest.importorskip("pyathena")
import sqlglot

from dbt_factory import engines

STATE = Path("/project/.factory")
OUT = STATE / "runs/DATA-101/round-1"


@pytest.fixture
def athena(monkeypatch):
    monkeypatch.setattr(engines, "project", lambda: type("P", (), {"state": STATE, "name": "shop"}))
    a = object.__new__(engines.Athena)
    a.c, a.sqlglot, a.s3_dir = {"raw_schema": "poc", "schema_prefix": "poc"}, sqlglot, "s3://b/x"
    return a


def test_names_are_mapped_to_this_build(athena):
    sql = athena.translate(OUT, "with t as (select id, min(d)::date as lo from raw.orders group by id) "
                                "select * from t join main_marts.fct as f on t.id = f.id "
                                "where (t.id, t.lo) is distinct from (f.id, f.lo)")
    assert '"poc".orders' in sql and '"poc__shop__run_data_101__round_1_marts".fct' in sql
    assert "CAST(MIN(d) AS DATE)" in sql and "::" not in sql


def test_names_survive_the_round_trip(athena):
    for schema in ("raw", "main", "main_marts"):
        assert athena.logical(OUT, athena.physical(OUT, schema)) == schema
    assert athena.logical(OUT, "poc__shop__run_data_101__round_10_marts") == "poc__shop__run_data_101__round_10_marts"


@pytest.mark.parametrize("sql", [
    "select * from finance.salaries",
    "select * from orders",
    "select * from raw.a where id in (select id from finance.salaries)",
    'select * from "rds"."raw"."a"',
    "select * from information_schema.tables",
    "select * from table(rds.system.query(query => 'select 1'))",
    "select 1; select 2",
    "drop table raw.a",
    "insert into raw.a select 1",
    "delete from raw.a",
    "create table raw.b as select 1 as a",
    "unload (select 1) to 's3://b/x' with (format = 'PARQUET')",
    "using external function f(x int) returns int lambda 'x' select f(1)",
])
def test_queries_cannot_leave_the_build(athena, sql):
    with pytest.raises((engines.Refused, sqlglot.errors.SqlglotError)):
        athena.translate(OUT, sql)


@pytest.mark.parametrize("sql, config, bad", [
    ('select 1 as a from "awsdatacatalog"."poc__shop__run_data_101__round_1_staging"."x"', {}, False),
    ('select 1 as a from "awsdatacatalog"."poc"."orders"', {}, False),
    ('select 1 as a from "awsdatacatalog"."filterbuy"."orders"', {}, True),
    ("select 1 as a", {"external_location": "s3://elsewhere/"}, True),
])
def test_models_are_checked_before_they_run(athena, sql, config, bad):
    node = {"resource_type": "model", "name": "m", "compiled_code": sql, "config": config,
            "schema": athena.space(OUT) + "_marts"}
    assert bool(athena.unsafe(OUT, {"nodes": {"m": node}}, {"nodes": {}})) is bad


def test_only_its_own_databases_are_removed(athena):
    mine = ["poc__shop__run_data_1__base_marts", "poc__shop__run_data_1__round_1", "poc__shop__run_data_1__round_1_marts", "poc__shop__run_data_1__round_10_marts"]
    others = ["poc", "poc__shop__prod_marts", "poc__shop__run_data_1_b__base_marts", "poc__shop__run_data_10__base", "sales"]
    pager = type("Pg", (), {"paginate": lambda s: [{"DatabaseList": [{"Name": n} for n in mine + others]}]})()
    athena.glue = type("G", (), {"get_paginator": lambda s, n: pager})()
    assert athena.databases(STATE / "runs/DATA-1/round-1") == mine[1:3]
    assert athena.databases(STATE / "runs/DATA-1") == mine


def test_cleaning_removes_only_its_own_files(athena):
    removed = []
    athena.databases, athena.delete_files, athena.AwsError = lambda f: [], removed.append, ()
    athena.clean(STATE / "runs/DATA-1")
    athena.clean(STATE / "runs/DATA-1/round-1")
    assert removed == ["s3://b/x/results/poc__shop__run_data_1__", "s3://b/x/results/poc__shop__run_data_1__round_1/"]


def test_sample_data_is_typed_and_never_replaced(athena, tmp_path):
    ddl, uploads = [], []
    athena.run_ddl = ddl.append
    athena.tables = lambda schema: [{"Name": "payments"}]
    athena.s3 = type("S", (), {"upload_file": lambda s, f, bucket, key: uploads.append((Path(f).stat().st_size > 0, bucket, key))})()
    lines = list(athena.load_raw(Path(__file__).parent / "project/raw_data", tmp_path))
    assert lines == ["created  poc.customers (10 rows)", "created  poc.orders (40 rows)",
                     "kept     poc.payments (already there)"]
    assert uploads[0] == (True, "b", "x/raw/customers/data.parquet")
    assert "`id` bigint, `customer_id` bigint, `ordered_at` date, `status` string" in ddl[2]


def test_drafts_have_their_own_databases(athena):
    out = STATE / "drafts/DATA-1"
    mine, others = ["poc__shop__drafts__data_1", "poc__shop__drafts__data_1_marts"], ["poc__shop__drafts__data_10_marts", "poc__shop__run_data_1__base_marts", "poc__shop__prod_marts"]
    pager = type("Pg", (), {"paginate": lambda s: [{"DatabaseList": [{"Name": n} for n in mine + others]}]})()
    athena.glue = type("G", (), {"get_paginator": lambda s, n: pager})()
    assert athena.databases(out) == mine
    assert athena.logical(out, "poc__shop__drafts__data_1_marts") == "main_marts"


@pytest.mark.parametrize("fails", [False, True])
def test_drafting_uses_the_engine_and_cleans_up(tmp_path, monkeypatch, fails):
    """The engine is a stand-in with another name, so this needs no AWS account."""
    from dbt_factory import agent, jira, util
    from test_factory import JIRA_DRAFT, Factory
    root, cleaned, prompts = Factory(tmp_path).root, [], []

    class Other(engines.DuckDB):
        name, sql_help = "Other SQL", "Use its rules. "

        def clean(self, folder):
            cleaned.append(folder.relative_to(root.resolve() / ".factory").as_posix())
            self.db(folder).unlink()

    def ask(team, step, prompt):
        prompts.append(prompt)
        if fails:
            raise util.Stop("no answer")
        return JIRA_DRAFT

    monkeypatch.chdir(root)
    monkeypatch.setattr(engines, "DuckDB", Other)
    monkeypatch.setattr(agent.Team, "ask", ask)
    for f in (engines.engine, util.project):
        f.cache_clear()
    try:
        if fails:
            with pytest.raises(util.Stop):
                jira.convert("DATA-105")
        else:
            jira.convert("DATA-105")
            assert "Amounts are right: fails today" in (root / "factory/tickets/DATA-105.yml").read_text()
    finally:
        for f in (engines.engine, util.project):
            f.cache_clear()
    assert cleaned == ["drafts/DATA-105"]
    assert "Other SQL queries" in prompts[0] and "Use its rules." in prompts[0] and "DuckDB queries" not in prompts[0]
    assert "raw.orders (id " in prompts[0]


def test_only_a_missing_table_counts_as_absent(athena):
    assert athena.absent(Exception("TABLE_NOT_FOUND: line 1:15: Table 'awsdatacatalog.poc.x' does not exist"))
    assert not athena.absent(Exception("COLUMN_NOT_FOUND: line 1:8: Column 'x' cannot be resolved"))


def test_a_ticket_cannot_bring_its_own_raw_data(tmp_path, monkeypatch):
    """Athena reads one raw schema, so a run on another folder would quietly test the wrong data."""
    import yaml

    from dbt_factory import pipeline, util
    from test_factory import Factory
    root = Factory(tmp_path).root
    ticket = root / "factory/tickets/DATA-101.yml"
    ticket.write_text(yaml.safe_dump({**yaml.safe_load(ticket.read_text()), "raw_data": "raw_data_incident"}))
    monkeypatch.chdir(root)
    monkeypatch.setattr(engines.DuckDB, "name", "Athena (Trino)")
    for f in (engines.engine, util.project):
        f.cache_clear()
    try:
        with pytest.raises(util.Stop, match="own raw_data"):
            pipeline.run("DATA-101", "replay")
        with pytest.raises(util.Stop, match="--raw only"):
            pipeline.watch("raw_data_incident")
    finally:
        for f in (engines.engine, util.project):
            f.cache_clear()


@pytest.mark.parametrize("sql, end", [
    ("select a from raw.t order by a", 'ORDER BY a LIMIT 11'), ("select a from raw.t limit 5", "LIMIT 5"),
    ("select a from raw.t limit 500", "LIMIT 11"), ("select a from raw.t union all select a from raw.u", "LIMIT 11"),
])
def test_a_persons_query_never_returns_more_rows(athena, sql, end):
    ran = []
    athena.execute = lambda out, sql, limit=None: ran.append(sql)
    athena.look(STATE / "prod", sql, 11, 30)
    assert ran[0].endswith(end) and '"poc".t' in ran[0]
    assert athena.estimate(STATE / "prod", sql)["tables"][0] == "raw.t" and ran[1].startswith("explain SELECT")


def test_a_namespace_keeps_runs_of_the_same_ticket_apart(athena, monkeypatch):
    plain = athena.space(STATE / "runs/DATA-1")
    monkeypatch.setenv("FACTORY_NAMESPACE", "r1")
    mine = "poc__shop__r1__run_data_1__base_marts"
    pager = type("Pg", (), {"paginate": lambda s: [{"DatabaseList": [{"Name": n} for n in (
        mine, "poc__shop__run_data_1__base_marts", "poc__shop__r2__run_data_1__base_marts")]}]})()
    athena.glue = type("G", (), {"get_paginator": lambda s, n: pager})()
    assert plain == "poc__shop__run_data_1" and athena.databases(STATE / "runs/DATA-1") == [mine]
    assert athena.logical(STATE / "runs/DATA-1/base", mine) == "main_marts"
    # There is one production and one sample, whoever builds them.
    assert athena.space(STATE / "prod") == "poc__shop__prod" and athena.space(STATE / "sample/raw") == "poc__shop__sample__raw"
    # Postgres allows only 63 characters, and the namespace must still count after shortening.
    athena.max_name = 63
    short = athena.space(STATE / "runs/DATA-1/round-1")
    monkeypatch.setenv("FACTORY_NAMESPACE", "r2")
    assert short != athena.space(STATE / "runs/DATA-1/round-1")
    monkeypatch.setenv("FACTORY_NAMESPACE", "a__b")
    with pytest.raises(engines.Stop):
        athena.space(STATE / "runs/DATA-1")


def test_dbt_gets_the_aws_sign_in_and_nothing_else(athena, monkeypatch):
    monkeypatch.setenv("AWS_ROLE_ARN", "role")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "secret")
    assert athena.env()["AWS_ROLE_ARN"] == "role" and all(k.startswith("AWS_") for k in athena.env())
    assert engines.DuckDB().env() == {}
