"""The sample in the warehouse, on the same real Postgres as test_postgres.py."""
import json
import re

import pytest

pytest.importorskip("psycopg2")
from test_factory import MARTS, last_gate  # noqa: E402
from test_postgres import db, factory, server  # noqa: E402, F401

from dbt_factory import engines, sample  # noqa: E402

LINK = '["raw.payments.order_id = raw.orders.id"]'


def configure(factory, text):
    policy = factory.root / "factory/policy.yml"
    policy.write_text(policy.read_text() + f"  sample: {text}\n")
    factory.commit("sample")


@pytest.fixture
def sampled(factory):  # noqa: F811
    configure(factory, "{rows: 3, links: %s}" % LINK)
    factory.out = factory.cli("sample")
    factory.sample = f"{factory.prefix}__shop__sample__raw"
    return factory


def test_rows_belong_together_and_hold_no_personal_data(sampled, server):  # noqa: F811
    s = sampled.sample
    assert "raw.orders.customer_id belongs to raw.customers.id" in sampled.out, sampled.out
    assert "masked: email, first_name" in sampled.out
    assert server.sql(f"select count(*) from {s}.customers") == ["3"]
    # Every order of the chosen customers, every payment of those orders, and nothing else.
    for t, where in (("orders", f"customer_id in (select id from {s}.customers)"),
                     ("payments", f"order_id in (select id from {s}.orders)")):
        assert server.sql(f"select id from {s}.{t} order by 1") == server.sql(f"select id from raw.{t} where {where} order by 1") != []
    assert server.sql(f"select count(*) from {s}.customers as a join raw.customers as b on a.email = b.email or a.first_name = b.first_name") == ["0"]
    assert all(re.fullmatch(r"user_\w{12}@example\.com", e) for e in server.sql(f"select email from {s}.customers where email is not null"))
    assert sampled.schemas() == [s]


def test_ticket_is_built_on_the_sample_and_judged_on_all_data(sampled):
    out, run = sampled.run("DATA-102")
    assert run["status"] == "awaiting_approval", out
    assert run["rounds"][-1]["gates"][-1]["name"] == "All data"
    assert "fct_orders: 8 of 40 rows change" in out
    assert [(d["data"], d["rows_after"], d["rows_changed"]) for d in run["diff"] if d["data"] == "all data"] == [("all data", 40, 8)]
    if few := [d for d in run["diff"] if d["data"] == "sample"]:
        assert few[0]["rows_after"] < 40
    assert sampled.schemas() == [sampled.sample]
    # Production holds all rows.
    assert "production build passed" in sampled.cli("approve", "DATA-102", "--by", "Dana")


def test_run_with_a_namespace_shares_the_sample_and_spares_other_runs(sampled, server, monkeypatch):  # noqa: F811
    other = f"{sampled.prefix}__shop__run_data_102__base_marts"  # the same ticket, on a laptop
    server.sql(f"create schema {other} authorization factory")
    monkeypatch.setenv("FACTORY_NAMESPACE", "r1a2b3c4d")
    out, run = sampled.run("DATA-102")
    assert run["status"] == "awaiting_approval" and run["rounds"][-1]["gates"][-1]["name"] == "All data", out
    assert sampled.schemas() == sorted([other, sampled.sample])


def test_problem_that_the_sample_hides_is_found(sampled, server):  # noqa: F811
    """This order is not in the sample, so only all data can show that the change breaks it."""
    hidden = server.sql(f"select max(id) from raw.orders where id not in (select id from {sampled.sample}.orders)")[0]
    sampled.fake_agent("DATA-102", {MARTS + "fct_orders.sql": lambda s: s.rstrip() + f"\nwhere orders.order_id <> {hidden}\n"},
                       keep_recording=True)
    out, run = sampled.run("DATA-102")
    assert run["status"] == "blocked" and last_gate(run)["name"] == "All data", out
    assert "On all data" in last_gate(run)["detail"], out
    assert sampled.schemas() == [sampled.sample]


def test_run_uses_all_data_when_the_sample_does_not_show_the_problem(sampled, server):  # noqa: F811
    server.sql(f"delete from {sampled.sample}.payments where status = 'failed'")
    out, run = sampled.run("DATA-102")
    assert "so this run uses all data" in out and run["status"] == "awaiting_approval", out
    assert len(run["rounds"][-1]["gates"]) == 8


def test_missing_or_old_sample_stops_the_run(factory, server):  # noqa: F811
    configure(factory, "{rows: 3}")
    out, _ = factory.run("DATA-102")
    assert "There is no sample yet" in out
    assert "payments: 3 rows (no known link to other tables" in factory.cli("sample")
    server.sql(f"alter table {factory.prefix}__shop__sample__raw.orders drop column status")
    out, _ = factory.run("DATA-102")
    assert "raw.orders has other columns now" in out


@pytest.mark.parametrize("text, message", [
    ("{row: 3}", "may hold: rows, main, links, mask"), ("{rows: 0}", "above 0"), ("{links: [raw.a = raw.b]}", "not a raw column"),
    ("{links: [raw.orders.id]}", "write `raw.payments"), ("{main: [raw.x]}", "names raw.x"), ("{mask: [raw.orders.x]}", "not a raw column"),
])
def test_bad_settings(factory, text, message):  # noqa: F811
    configure(factory, text)
    assert message in factory.cli("sample")


def test_harder_tables(db, server):  # noqa: F811
    """A table that refers to itself, keys of different types, json, short text, and a table with too many rows."""
    s = db.c["schema_prefix"] + "_src"
    server.sql(f"""create schema {s};
        create table {s}.staff (id int, boss int, phone bigint, birth_date date, note jsonb, code varchar(8), address_id int);
        insert into {s}.staff select i, nullif(i - 1, 0), 5500000 + i, '1980-01-01', '{{"to": "dana@corp.com"}}', 'x@y.com', i
          from generate_series(1, 15) as i;
        create table {s}.shifts (id int, staff_id text);
        insert into {s}.shifts select i, '15' from generate_series(1, 200) as i;
        grant usage on schema {s} to factory; grant select on all tables in schema {s} to factory""")
    db.c.update(raw_schema=s, sample={"rows": 2})
    tables = {}
    for _, t, c, d in db.catalog_columns([s]):
        tables.setdefault(("raw", t), {})[c] = d
    staff, shifts = ("raw", "staff"), ("raw", "shifts")
    links = [sample.Link(shifts, "staff_id", staff, "id"), sample.Link(staff, "boss", staff, "id")]
    steps = {shifts: None, staff: None}
    masked = {staff: {"phone", "birth_date"}, shifts: set()}
    counts = db.fill_sample(tables, steps, links, masked, 2, "[^@ ]+@[^@ ]+[.][a-z]+")
    assert counts == {shifts: (2, False), staff: (15, False)}  # the whole chain above 15
    new = db.sample_schemas["raw"]
    assert server.sql(f"select count(*) from {new}.staff as a join {s}.staff as b on a.id = b.id and a.address_id = b.address_id "
                      "where a.phone <> b.phone and a.birth_date <> b.birth_date and a.note::text not like '%dana%' and a.code <> b.code") == ["15"]
    with engines.using_sample(True):
        db.check_sample()
    # Belonging rows have a limit.
    counts = db.fill_sample(tables, {staff: None, shifts: links[0]}, links, masked, 1, "@")
    assert counts[shifts][0] <= 50


def test_plan_starts_where_most_belongs():
    L = sample.Link
    c, o, i, p, x = (("raw", t) for t in ("customers", "orders", "items", "products", "alone"))
    links = [L(o, "c", c, "id"), L(i, "o", o, "id"), L(i, "p", p, "id")]
    steps = sample.plan([c, o, i, p, x], links, [])
    assert list(steps)[:3] == [c, o, i] and steps[p] is None and steps[x] is None
    assert list(sample.plan([c, o, i, p, x], links, [p]))[:2] == [p, i]


@pytest.mark.parametrize("sql, found", [
    ("select id as order_id from raw.orders", ("raw", "orders")),
    ("with s as (select * from raw.orders), r as (select cast(id as bigint) as order_id from s) select * from r", ("raw", "orders")),
    ("select id + 1 as order_id from raw.orders", None),
    ("select max(id) as order_id from raw.orders", None),
])
def test_columns_are_followed_only_through_plain_copies(db, sql, found):  # noqa: F811
    m = {"sources": {}, "nodes": {"model.a": {"resource_type": "model", "schema": "s", "alias": "a", "compiled_code": sql}}}
    got = sample.Tracer(m, {("raw", "orders"): {"id": "integer", "status": "text"}}).trace("model.a", "order_id")
    assert got == (found and (found, "id"))


def test_masks_need_no_guessing(db):  # noqa: F811
    a, b = (db.run(f"select {db.mask('email', 'text', True, salt, '@')} from raw.customers order by id")[1] for salt in "ab")
    assert a != b and len(a) == 10
    assert json.dumps(a).count("@example.com") == sum(1 for r in a if r[0])


