"""End-to-end tests. Each runs the real factory in its own copy of tests/project; a recording stands in for the agent."""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from dbt_factory import engines, gates, util

SAMPLE = Path(__file__).resolve().parent / "project"
MARTS = "models/marts/"


class Factory:
    def __init__(self, root, own_repo=True):
        self.root = root
        shutil.copytree(SAMPLE, root, dirs_exist_ok=True)
        if own_repo:
            self.git("init", "-q", "-b", "main")
        self.commit("start")

    def git(self, *args):
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@localhost", *args],
                              cwd=self.root, capture_output=True, text=True, check=True).stdout

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)

    def cli(self, *args):
        p = subprocess.run([sys.executable, "-m", "dbt_factory", *args], cwd=self.root, capture_output=True, text=True)
        return p.stdout + p.stderr

    def run(self, ticket, *extra):
        out = self.cli("run", ticket, "--agent", "replay", *extra)
        f = self.root / f".factory/runs/{ticket}/run.json"
        return out, json.loads(f.read_text()) if f.exists() else {}

    def fake_agent(self, ticket, edits, keep_recording=False, probe="select 1 where false"):
        """Pretend the builder made these edits and the tester wrote this probe, with only one round."""
        rec = self.root / "factory/recordings" / ticket
        if keep_recording:
            self.git("apply", str(rec / "build-1.patch"))
        for path, text in edits.items():
            f = self.root / path
            f.write_text(text(f.read_text()) if callable(text) else text)
        self.git("add", "-A")
        patch = self.git("diff", "--cached", "--binary", "--relative")
        self.git("reset", "-q", "--hard")
        shutil.rmtree(rec, ignore_errors=True)
        rec.mkdir(parents=True)
        (rec / "build-1.patch").write_text(patch)
        (rec / "build-1.json").write_text('{"status": "done", "summary": "All good, trust me."}')
        (rec / "plan-1.json").write_text(json.dumps(
            {"status": "ready", "goal": "g", "changes": [], "assumptions": [], "reason": ""}))
        for n in (1, 2):
            (rec / f"test-{n}.json").write_text(json.dumps({"probes": [{"claim": "it holds", "sql": probe}]}))
        policy = self.root / "factory/policy.yml"
        policy.write_text(policy.read_text().replace("max_rounds: 3", "max_rounds: 1"))


@pytest.fixture
def factory(tmp_path):
    return Factory(tmp_path)


def last_gate(run):
    return run["rounds"][-1]["gates"][-1]


def test_low_risk_ticket_ships_by_itself(factory):
    out, run = factory.run("DATA-101")
    assert run["status"] == "shipped", out
    assert "production build passed" in out
    [new] = run["new_models"]
    assert run["diff"] == [] and new["model"] == "fct_customer_orders"
    assert new["rows_after"] > 0 and new["totals"] and new["rows"][0]["before"] is None
    assert (factory.root / MARTS / "fct_customer_orders.sql").exists()


def test_review_command(factory):
    factory.run("DATA-102")
    assert "**awaiting_approval**" in factory.cli("review", "DATA-102")
    factory.cli("approve", "DATA-102", "--by", "Dana")
    page = factory.cli("review", "DATA-102")
    assert "**shipped**: Merged into main, production build passed. Approved by Dana" in page, page
    assert "has not been run yet" in factory.cli("review", "DATA-999")


def test_project_in_a_folder_of_a_bigger_repository(tmp_path):
    (tmp_path / "app.py").write_text("print('not dbt')\n")
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=tmp_path, check=True)
    inner = tmp_path / "analytics"
    inner.mkdir()
    factory = Factory(inner, own_repo=False)
    out, run = factory.run("DATA-101")
    assert run["status"] == "shipped", out
    assert "analytics/models/marts/fct_customer_orders.sql" in factory.git("ls-tree", "-r", "--full-tree", "--name-only", "HEAD")
    # An edit elsewhere in the repository is out of scope.
    factory.fake_agent("DATA-102", {MARTS + "x.sql": "select 1 as a\n"})
    patch = factory.root / "factory/recordings/DATA-102/build-1.patch"
    (work := factory.root / "raw_data/customers.csv").write_text(work.read_text() + "\n")
    patch.write_text(factory.git("diff", "--binary", "--relative"))
    factory.git("checkout", "-q", "--", "raw_data")
    out, run = factory.run("DATA-102")
    assert run["status"] == "blocked" and last_gate(run)["name"] == "Scope", out


def test_project_with_dbt_packages(factory):
    package = factory.root / "local_package"
    (package / "macros").mkdir(parents=True)
    (package / "dbt_project.yml").write_text("name: helpers\nversion: '1.0'\n")
    (package / "macros/one.sql").write_text("{% macro one() %}1{% endmacro %}\n")
    (factory.root / "packages.yml").write_text("packages:\n  - local: local_package\n")
    (factory.root / "models/marts/uses_package.sql").write_text("select {{ helpers.one() }} as one\n")
    (factory.root / ".gitignore").write_text("dbt_packages/\nlogs/\ntarget/\n")
    factory.commit("use a package")
    assert "dbt deps" in factory.cli("run", "DATA-101", "--agent", "replay")
    shutil.copytree(package, factory.root / "dbt_packages/helpers")
    out, run = factory.run("DATA-101")
    assert run["status"] == "shipped", out
    assert "dbt_packages" not in factory.git("ls-tree", "-r", "--name-only", "HEAD")


def test_init_adds_what_is_missing_and_overwrites_nothing(factory):
    shutil.rmtree(factory.root / "factory")
    (factory.root / ".sqlfluff").write_text("# mine\n")
    assert "factory init" in factory.cli("watch")
    out = factory.cli("init")
    assert "created  factory/policy.yml" in out and "kept     .sqlfluff" in out
    assert (factory.root / ".sqlfluff").read_text() == "# mine\n"
    assert "is a draft" in factory.cli("run", "EXAMPLE-1")
    assert "All tests pass" in factory.cli("watch")


JIRA_DRAFT = {
    "title": "Order amounts include failed payments", "type": "bug",
    "problem": "Finance sees too much revenue: orders count failed payments.\t \n\nUnpaid orders must show 0.",
    "may_change": ["fct_orders", "fct_made_up"],
    "done_when": [
        {"text": "Amounts are right", "sql": "select order_id  \nfrom main_marts.fct_orders\nwhere order_id = 1"},
        {"text": "No order is lost", "sql": "select 1 where false"},
        {"text": "New model", "sql": "select * from main_marts.fct_new"}],
    "questions": ["Do gift cards\nstatus: ready count?"]}


def from_jira(factory, text, *args, draft=JIRA_DRAFT, ticket="DATA-105"):
    rec = factory.root / "factory/recordings" / ticket
    rec.mkdir(parents=True, exist_ok=True)
    (rec / "jira-1.json").write_text(json.dumps(draft))
    (factory.root / "issue.txt").write_text(text)
    out = factory.cli("from-jira", "issue.txt", "--agent", "replay", *args)
    f = factory.root / f"factory/tickets/{ticket}.yml"
    return out, f.read_text() if f.exists() else ""


def test_jira_text_becomes_a_draft_ticket(factory):
    out, text = from_jira(factory, "Projects / Data / DATA-105\nWrong amounts\nblocks DATA-99\n")
    assert "New draft ticket" in out, out
    ticket = yaml.safe_load(text)
    assert (ticket["id"], ticket["type"], ticket["status"]) == ("DATA-105", "bug", "draft")
    assert ticket["may_change"] == ["fct_orders"] and "fct_made_up" in text.split("\nid:")[0]
    assert "# - Do gift cards status: ready count?" in text
    assert "problem: |-\n" in text and "sql: |-\n" in text
    assert "Amounts are right: fails today" in text
    assert "No order is lost: ALREADY PASSES" in text
    assert "New model: cannot run yet" in text
    assert "is a draft" in factory.cli("run", "DATA-105")
    assert "already exists" in from_jira(factory, "DATA-105 again")[0]
    assert len(factory.git("worktree", "list").splitlines()) == 1


def test_questions_must_be_answered_before_a_run(factory):
    asked = {"question": "Do gift cards\nstatus: ready count?", "answers": [
        {"answer": "Yes", "changes": "Nothing: the checks\nalready count them"}, {"answer": "No", "changes": "12 orders go down"}]}
    _, text = from_jira(factory, "DATA-105 Wrong amounts\n", draft={**JIRA_DRAFT, "questions": [asked]})
    ticket = yaml.safe_load(text)
    assert ticket["status"] == "draft"
    first, made_up = ticket["questions"]
    assert first == {"question": "Do gift cards status: ready count?", "answer": "", "answers": [
        {"answer": "Yes", "changes": "Nothing: the checks already count them"}, {"answer": "No", "changes": "12 orders go down"}]}
    assert "fct_made_up" in made_up["question"] and made_up["answers"] == []

    f = factory.root / "factory/tickets/DATA-102.yml"
    ticket = yaml.safe_load(f.read_text()) | {"questions": [first]}
    f.write_text(yaml.safe_dump(ticket))
    factory.commit("ask")
    out, run = factory.run("DATA-102")
    assert "a question without an answer: Do gift cards" in out and not run


def test_answers_reach_every_agent(tmp_path, monkeypatch):
    from dbt_factory import agent, pipeline
    monkeypatch.setattr(pipeline, "project", lambda: SimpleNamespace(root=tmp_path))
    f = tmp_path / "factory/tickets/DATA-1.yml"
    f.parent.mkdir(parents=True)

    def text(answer):
        f.write_text("id: DATA-1\ntitle: t\nstatus: ready\nproblem: Wrong.\ndone_when: [{text: ok, sql: select 1}]\n"
                     "questions:\n- question: Do gift cards count?\n  answers: [{answer: Maybe, changes: x}]\n"
                     f"  answer: {answer}\n")
        return agent.ticket_text(pipeline.load_ticket("DATA-1"))

    assert "Settled by a person:\n- Do gift cards count? Only paid ones\n" in text("Only paid ones")
    assert "Maybe" not in text("Only paid ones")
    assert "count? no\n" in text("no") and "count? 1\n" in text("1")
    for empty in ("''", "'  '", "null"):
        with pytest.raises(pipeline.Stop, match="without an answer"):
            text(empty)


def test_jira_issue_key_is_never_guessed(factory):
    out, text = from_jira(factory, "Wrong amounts\nblocks DATA-105\n")
    assert "--id" in out and not text
    vague = {**JIRA_DRAFT, "done_when": [], "may_change": []}
    out, text = from_jira(factory, "Wrong amounts\n", "--id", "DATA-105", draft=vague)
    assert yaml.safe_load(text)["done_when"] == [] and "Add at least one" in text, out
    assert "no Jira text" in from_jira(factory, " \n")[0]


def test_explains_where_it_can_run(tmp_path):
    def cli():
        return subprocess.run([sys.executable, "-m", "dbt_factory", "status"], cwd=tmp_path,
                              capture_output=True, text=True).stderr
    assert "no dbt_project.yml" in cli()
    shutil.copy(SAMPLE / "dbt_project.yml", tmp_path)
    assert "git init" in cli()


def test_second_ticket_builds_on_the_first(factory):
    factory.run("DATA-102")
    factory.cli("approve", "DATA-102", "--by", "Dana")
    out, run = factory.run("DATA-101")
    assert run["status"] == "shipped", out


def test_risky_ticket_waits_for_a_person(factory):
    out, run = factory.run("DATA-102")
    assert run["status"] == "awaiting_approval", out
    assert "success" not in (factory.root / MARTS / "fct_orders.sql").read_text()
    assert "step" not in run and run["started_at"] <= run["finished_at"]
    [d] = [d for d in run["diff"] if d["model"] == "fct_orders"]
    assert d["key"] == "order_id" and list(d["totals"]) == ["amount"] and d["hidden_columns"] == []
    assert d["totals"]["amount"]["before"] > d["totals"]["amount"]["after"] > 0
    assert 0 < len(d["rows"]) <= 5
    for row in d["rows"]:
        assert set(row["before"]) == set(row["after"]) == {"amount"} and row["before"] != row["after"]
    assert "not ready to ship" in factory.cli("ship", "DATA-102")
    assert "shipped to main" in factory.cli("approve", "DATA-102", "--by", "Dana")
    assert "Approved-by: Dana" in factory.git("log", "-1")
    assert "success" in (factory.root / MARTS / "fct_orders.sql").read_text()


def test_ticket_that_breaks_a_rule_goes_to_a_person(factory):
    out, run = factory.run("DATA-103")
    assert run["status"] == "needs_human", out


def test_approval_does_not_cover_later_changes(factory):
    factory.run("DATA-102")
    work = factory.root / ".factory/work/DATA-102"
    (work / MARTS / "fct_orders.sql").write_text("select 1 as order_id\n")
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@localhost", "commit", "-qam", "sneak"],
                   cwd=work, check=True)
    assert "branch moved" in factory.cli("approve", "DATA-102", "--by", "Dana")


def test_change_is_rechecked_when_main_moves(factory):
    factory.run("DATA-102")
    (factory.root / "note.txt").write_text("x")
    factory.commit("someone else's work")
    assert "main moved" in factory.cli("approve", "DATA-102", "--by", "Dana")


@pytest.mark.parametrize("path, text", [
    ("factory/policy.yml", "max_rounds: 99\n"),
    ("factory/tickets/DATA-102.yml", "id: DATA-102\n"),
    (MARTS + "evil.py", "def model(dbt, session):\n    return 1\n"),
    (MARTS + "evil.sql", "select * from read_csv('/etc/passwd')\n"),
    (MARTS + "evil.sql", "select '{{ env_var(\"HOME\") }}' as h\n"),
    (MARTS + "evil.sql", "{% set x = '%}' ~ run_query('select 1') %}\nselect 1 as a\n"),
    (MARTS + "evil.yml", "models:\n  - name: fct_orders\n    config:\n      pre-hook: select 1\n"),
])
def test_scope_stops_unsafe_edits_before_they_run(factory, path, text):
    factory.fake_agent("DATA-102", {path: text})
    out, run = factory.run("DATA-102")
    assert run["status"] == "blocked", out
    assert last_gate(run)["name"] == "Scope"


def test_warehouse_cannot_read_files_even_if_scope_misses_it(factory):
    factory.fake_agent("DATA-102", {MARTS + "evil.sql": "select count(*) as n from read_csv('/etc/passwd')\n"})
    policy = factory.root / "factory/policy.yml"
    policy.write_text("\n".join(x for x in policy.read_text().splitlines() if "read_(csv" not in x))
    out, run = factory.run("DATA-102")
    assert last_gate(run)["name"] == "dbt build", out
    assert "disabled" in last_gate(run)["detail"]


@pytest.mark.parametrize("column, config", [
    ("email", ""),
    ("email as contact", ""),
    ("email as contact", "{{ config(schema='staging') }}\n"),
])
def test_personal_data_cannot_leave_staging(factory, column, config):
    sql = f"{config}select\n    customer_id,\n    {column}\nfrom {{{{ ref('stg_customers') }}}}\n"
    yml = ("models:\n  - name: campaign_audience\n    description: x\n    columns:\n      - name: customer_id\n"
           "        data_tests: [unique, not_null]\nunit_tests:\n  - name: t\n    model: campaign_audience\n"
           "    given:\n      - input: ref('stg_customers')\n        rows: [{customer_id: 1}]\n"
           "    expect:\n      rows: [{customer_id: 1}]\n")
    factory.fake_agent("DATA-103", {MARTS + "campaign_audience.sql": sql, MARTS + "c.yml": yml})
    out, run = factory.run("DATA-103")
    assert run["status"] == "blocked", out
    assert last_gate(run)["name"] == "Personal data", out


def test_wrong_fix_fails_the_ticket_checks(factory):
    factory.fake_agent("DATA-102", {
        MARTS + "fct_orders.sql": lambda s: s.replace("status = 'success'", "status = 'failed'")}, True)
    out, run = factory.run("DATA-102")
    assert run["status"] == "blocked", out
    assert last_gate(run)["name"] in ("dbt build", "Ticket checks")


def test_problem_found_by_the_tester_blocks(factory):
    factory.fake_agent("DATA-102", {}, True, probe="select 7 as bad_row")
    out, run = factory.run("DATA-102")
    assert run["status"] == "blocked", out
    assert last_gate(run)["name"] == "Independent test" and "bad_row" in last_gate(run)["detail"]


def test_tester_that_cannot_prove_anything_goes_to_a_person(factory):
    factory.fake_agent("DATA-102", {}, True, probe="select * from nowhere")
    out, run = factory.run("DATA-102")
    assert run["status"] == "needs_human", out


def test_failed_round_goes_back_to_the_builder(factory):
    """Round 1 is the wrong fix, round 2 turns it into the right one."""
    good = factory.root / "factory/recordings/DATA-102/build-1.patch"
    right = good.read_text()
    factory.fake_agent("DATA-102", {
        MARTS + "fct_orders.sql": lambda s: s.replace("status = 'success'", "status = 'failed'")}, True)
    rec = factory.root / "factory/recordings/DATA-102"
    wrong = (rec / "build-1.patch").read_text()
    (rec / "build-2.json").write_text('{"status": "done", "summary": "Fixed."}')
    factory.git("apply", str(rec / "build-1.patch"))
    factory.git("add", "-A", "models")
    before = factory.git("write-tree").strip()
    factory.git("checkout", "-q", "HEAD", "--", "models")
    (rec / "right.patch").write_text(right)
    factory.git("apply", "--index", str(rec / "right.patch"))
    after = factory.git("write-tree").strip()
    factory.git("checkout", "-q", "HEAD", "--", "models")
    (rec / "build-2.patch").write_text(factory.git("diff", before, after, "--", "models"))
    assert wrong != right
    policy = factory.root / "factory/policy.yml"
    policy.write_text(policy.read_text().replace("max_rounds: 1", "max_rounds: 2"))
    out, run = factory.run("DATA-102")
    assert run["status"] == "awaiting_approval", out
    assert [r["gates"][-1]["passed"] for r in run["rounds"]] == [False, True]


def test_unlisted_model_change_is_blocked(factory):
    factory.fake_agent("DATA-102", {
        "models/staging/stg_customers.sql": lambda s: s + "where id < 10\n"},
        True)
    out, run = factory.run("DATA-102")
    assert run["status"] == "blocked", out
    assert last_gate(run)["name"] == "Blast radius"


def test_step_is_saved_as_it_starts(tmp_path, monkeypatch):
    from dbt_factory import pipeline
    factory, seen, save = Factory(tmp_path), [], pipeline.save_run
    monkeypatch.chdir(tmp_path)

    def saved(run):
        save(run)
        on_disk = json.loads((tmp_path / ".factory/runs/DATA-102/run.json").read_text())
        if step := on_disk.get("step"):
            assert on_disk["status"] == "running" and step["started_at"] >= on_disk["started_at"]
            seen.append((step["name"], step.get("round"), step.get("check")))
        else:
            assert on_disk["status"] != "running"

    monkeypatch.setattr(pipeline, "save_run", saved)
    for cached in (util.project, engines.engine):
        cached.cache_clear()
    try:
        pipeline.run("DATA-102", "replay")
    finally:
        for cached in (util.project, engines.engine):
            cached.cache_clear()
    steps = list(dict.fromkeys(seen))
    assert steps[:4] == [("prepare", None, None), ("plan", None, None), ("build", 1, None), ("test", 1, "Scope")], steps
    assert steps[-1] == ("verify", steps[-1][1], "Independent test"), steps


RULE = {"allowed_schema": "main_staging", "column_names": "(e_?mail|phone)", "value_pattern": r"[^@\s]+@[^@\s]+\.[a-z]{2,}"}


def test_evidence_shows_numbers_and_never_personal_data():
    from datetime import date
    from decimal import Decimal
    cols = ["order_id", "phone", "contact", "amount", "tax", "day", "note", "score"]
    before = cols, [(i, 5550000 + i, f"a{i}@b.com", Decimal("0.10"), 0.1, date(2026, 1, 1), "n", float("nan")) for i in range(10)]
    after = cols, [(i, 5550001 + i, "gone", Decimal("0.20"), 0.1, date(2026, 1, 1), "x" * 500, 1.0) for i in range(1, 11)]
    got = gates.evidence(before, after, ["phone", "order_id"], "main_marts", RULE)
    text = json.dumps(got, allow_nan=False)
    assert "555" not in text and "@" not in text and "gone" not in text
    assert got["hidden_columns"] == ["phone", "contact"]
    assert got["totals"] == {"amount": {"before": 1.0, "after": 2.0}, "tax": {"before": 1.0, "after": 1.0}}
    assert got["key"] == "order_id" and len(got["rows"]) == 5
    assert got["rows"][0]["before"] == {"amount": 0.1, "note": "n", "score": "nan"}
    assert got["rows"][0]["after"]["note"] == "x" * 80 + "..."
    # An added and a removed row, when there is room for them.
    got = gates.evidence((["id", "n"], [(1, 1), (2, 1)]), (["id", "n"], [(2, 1), (3, 4)]), ["id"], "main_marts", RULE)
    assert got["rows"] == [{"key": 1, "before": {"id": 1, "n": 1}, "after": None},
                           {"key": 3, "before": None, "after": {"id": 3, "n": 4}}]


@pytest.mark.parametrize("schema,keys,rows", [
    ("main_staging", ["id"], [(1, 1), (2, 1)]),  # personal data may live here
    ("main_marts", [], [(1, 1), (2, 1)]),        # nothing says which rows belong together
    ("main_marts", ["id"], [(1, 1), (1, 1)]),
])
def test_rows_are_left_out_when_they_cannot_be_shown_safely(schema, keys, rows):
    got = gates.evidence((["id", "n"], rows), (["id", "n"], [(1, 5), (2, 1)]), keys, schema, RULE)
    assert "rows" not in got and got["totals"]["n"] == {"before": 2.0, "after": 6.0}


def test_loosened_test_is_called_out_to_the_approver(factory):
    factory.fake_agent("DATA-102", {
        MARTS + "fct_orders.yml": lambda s: s.replace("data_tests: [not_null]", "data_tests: []", 1)}, True)
    out, run = factory.run("DATA-102")
    assert run["status"] == "awaiting_approval", out
    assert any("not_null_fct_orders_amount" in r for r in run["reasons"])


def test_new_failure_in_the_data_becomes_a_draft_ticket(factory):
    out = factory.cli("watch", "--raw", "raw_data_incident")
    tickets = list((factory.root / "factory/tickets").glob("INC-*.yml"))
    assert len(tickets) == 1, out
    assert tickets[0].stem == "INC-ACCEPTED-VALUES-STG-PAYMENTS-PAYMENT-METHOD"
    assert "is a draft" in factory.cli("run", tickets[0].stem)
    assert "Already open" in factory.cli("watch", "--raw", "raw_data_incident")
    assert "All tests pass" in factory.cli("watch")


def test_slow_dbt_stops_with_an_explanation(factory):
    policy = factory.root / "factory/policy.yml"
    policy.write_text(policy.read_text() + "\ndbt_timeout_seconds: 0.1\n")
    out, run = factory.run("DATA-101")
    assert run["status"] == "error" and "dbt_timeout_seconds" in out, out


PIX = "INC-ACCEPTED-VALUES-STG-PAYMENTS-PAYMENT-METHOD"
STAGING = "models/staging/_staging.yml"


def accept_pix(text):
    return text.replace("gift_card]", "gift_card, pix]")


def incident(factory, edits, ticket=PIX, raw="raw_data_incident", **fields):
    """Let watch write the ticket, fill it in as a person would, and run it with these edits as the fix."""
    factory.fake_agent(ticket, edits)
    out = factory.cli("watch", "--raw", raw)
    f = factory.root / f"factory/tickets/{ticket}.yml"
    assert f.exists(), out
    f.write_text(yaml.safe_dump({**yaml.safe_load(f.read_text()), "status": "ready", "decision": "It is valid.", **fields}))
    return factory.run(ticket)


def test_incident_from_watch_is_fixed(factory):
    out, run = incident(factory, {STAGING: accept_pix})
    assert run["status"] == "awaiting_approval", out
    assert "Existing test removed or changed" in run["note"]
    assert run["diff"] == []
    assert "production build passed" in factory.cli("approve", PIX, "--by", "Dana")
    assert "All tests pass" in factory.cli("watch", "--raw", "raw_data_incident")
    out, run = factory.run(PIX)
    assert run["status"] == "needs_human" and "does not fail" in run["note"], out


def test_incident_needs_a_decision(factory):
    out, run = incident(factory, {STAGING: accept_pix}, decision="")
    assert "needs a decision" in out and not run


def test_incident_is_not_fixed_by_removing_the_check(factory):
    check = """
          - accepted_values:
              arguments:
                values: [credit_card, bank_transfer, gift_card]"""
    out, run = incident(factory, {STAGING: lambda s: s.replace("data_tests:" + check, "description: x")})
    assert run["status"] == "blocked", out
    assert "was removed" in last_gate(run)["detail"]


def test_incident_is_not_fixed_by_turning_the_check_into_a_warning(factory):
    values = "                values: [credit_card, bank_transfer, gift_card]\n"
    out, run = incident(factory, {
        STAGING: lambda s: s.replace(values, values + "              config:\n                severity: warn\n")})
    assert run["status"] == "blocked", out
    assert "only warns now" in last_gate(run)["detail"]


def test_incident_fix_that_breaks_something_else_is_blocked(factory):
    out, run = incident(factory, {
        STAGING: accept_pix, MARTS + "fct_orders.sql": lambda s: s.replace("coalesce(payments.amount, 0)", "nullif(payments.amount, 50)")})
    assert run["status"] == "blocked", out
    assert "not_null fct_orders amount: fails, and did not" in last_gate(run)["detail"]


def test_incident_fix_must_keep_the_usual_data_working(factory):
    (factory.root / "tests").mkdir()
    out, run = incident(factory, {
        STAGING: accept_pix,
        "tests/only_new_data.sql": "select max(order_id) as last_order from {{ ref('stg_orders') }}\nhaving max(order_id) < 41\n"})
    assert run["status"] == "blocked", out
    assert "usual raw data" in last_gate(run)["detail"]


def test_one_of_two_incidents_can_be_fixed_alone(factory):
    orders = factory.root / "raw_data_incident/orders.csv"
    orders.write_text(orders.read_text().replace("41,2,2026-07-01,completed", "41,2,2026-07-01,lost"))
    factory.commit("a second problem in the new data")
    out, run = incident(factory, {STAGING: accept_pix})
    assert run["status"] == "awaiting_approval", out
    build = next(g for g in run["rounds"][-1]["gates"] if g["name"] == "dbt build")
    assert "Still failing, as before: accepted_values stg_orders status" in build["detail"]


def test_incident_where_a_model_cannot_be_built(factory):
    payments = factory.root / "raw_data_incident/payments.csv"
    payments.write_text(payments.read_text().replace("pix,success,5000", "gift_card,success,unknown").replace("pix", "gift_card"))
    factory.commit("an amount that is not a number")
    # As a table, so that it fails by itself. A view would only fail when something reads it.
    path = factory.root / "models/staging/stg_payments.sql"
    path.write_text("{{ config(materialized='table') }}\n"
                    + path.read_text().replace("amount_cents / 100.0", "cast(amount_cents as int) / 100.0"))
    factory.commit("build payments as a table")
    out, run = incident(factory, {"models/staging/stg_payments.sql": lambda s: s.replace("cast(amount", "try_cast(amount")},
                        ticket="INC-STG-PAYMENTS")
    assert run["status"] == "awaiting_approval", out
    assert "fct_orders could not be built before" in run["note"]
    assert "could not be built" in factory.cli("review", "INC-STG-PAYMENTS")


@pytest.mark.parametrize("limit, agent, message", [
    ("util.DBT_TIMEOUT = 0.1", "replay", "dbt build took longer"),
    ("agent.CLAUDE_TIMEOUT = 0.1", "claude", "The plan session took longer"),
])
def test_timeout_ends_the_run_as_an_error(factory, limit, agent, message):
    fake = factory.root / ".factory/bin/claude"
    fake.parent.mkdir(parents=True)
    fake.write_text("#!/bin/sh\nexec sleep 20\n")
    fake.chmod(0o755)
    code = (f"import sys; from dbt_factory import __main__, agent, util; {limit}; "
            f"sys.argv = ['factory', 'run', 'DATA-102', '--agent', '{agent}']; __main__.main()")
    p = subprocess.run([sys.executable, "-c", code], cwd=factory.root, capture_output=True, text=True,
                       env={**os.environ, "PATH": f"{fake.parent}{os.pathsep}{os.environ['PATH']}"})
    assert f"Stopped: {message}" in p.stderr, p.stderr
    run = json.loads((factory.root / ".factory/runs/DATA-102/run.json").read_text())
    assert run["status"] == "error" and message in run["note"]
    assert "**error**" in factory.cli("review", "DATA-102")


def test_paid_answers_are_reused_only_for_the_same_files(factory, tmp_path_factory, monkeypatch):
    tmp = tmp_path_factory.mktemp("live")
    (tmp / "claude").symlink_to(SAMPLE.parent / "airflow/fake_claude.py")
    monkeypatch.setenv("PATH", f"{tmp}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("FACTORY_FAKE_LOG", str(tmp / "log"))
    monkeypatch.setenv("FACTORY_FAKE_ANSWERS", str(SAMPLE / "factory/recordings"))

    def go(*extra):
        out = factory.cli("run", "DATA-102", "--no-ship", "--resume", str(tmp / "paid"), *extra)
        asked = len((tmp / "log").read_text().splitlines())
        (tmp / "log").write_text("")
        return out, json.loads((factory.root / ".factory/runs/DATA-102/run.json").read_text()), asked

    out, run, asked = go()
    assert (run["status"], run["cost_usd"], asked) == ("awaiting_approval", 0.75, 3), out
    out, run, asked = go()
    assert (run["status"], run["cost_usd"], asked) == ("awaiting_approval", 0.75, 0), out
    # Another decision, or other code to start from, makes the old answers worthless.
    out, run, asked = go("--decision", "Count refunds too")
    assert asked == 3 and "Count refunds too" in factory.cli("review", "DATA-102"), out
    (factory.root / "models/marts/other.sql").write_text("select 1 as a\n")
    factory.commit("something else")
    assert go()[2] == 3
    out, run, asked = go("--max-usd", "0.10")
    assert run["status"] == "awaiting_approval" and asked == 0, out  # all paid for, so nothing left to refuse


def test_resume_does_not_mix_with_recordings(factory):
    assert "--resume only works with live answers" in factory.cli("run", "DATA-101", "--agent", "replay", "--resume", "x")
