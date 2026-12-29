"""End-to-end tests. Each runs the real factory in its own clone; a recording stands in for the agent."""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO = Path(__file__).resolve().parent.parent
MARTS = "dbt_project/models/marts/"


class Factory:
    def __init__(self, root):
        self.root = root
        # The recordings fit the sample project as it was in the first commit, before any ticket shipped.
        first = subprocess.check_output(["git", "rev-list", "--max-parents=0", "HEAD"], cwd=REPO, text=True).split()[-1]
        sample = subprocess.run(["git", "archive", first, "dbt_project", "raw_data", "raw_data_incident",
                                 "recordings", "tickets"], cwd=REPO, capture_output=True, check=True).stdout
        subprocess.run(["tar", "-x", "-C", str(root)], input=sample, check=True)
        for item in ("factory", "policy.yml", "AGENT_RULES.md", ".sqlfluff", ".gitignore"):
            src = REPO / item
            shutil.copytree(src, root / item) if src.is_dir() else shutil.copy(src, root / item)
        self.git("init", "-q", "-b", "main")
        self.commit("start")

    def git(self, *args):
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@localhost", *args],
                              cwd=self.root, capture_output=True, text=True, check=True).stdout

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)

    def cli(self, *args):
        p = subprocess.run([sys.executable, "-m", "factory", *args], cwd=self.root, capture_output=True, text=True,
                           env={**os.environ, "FACTORY_ROOT": str(self.root)})
        return p.stdout + p.stderr

    def run(self, ticket, *extra):
        out = self.cli("run", ticket, "--agent", "replay", *extra)
        f = self.root / f".factory/runs/{ticket}/run.json"
        return out, json.loads(f.read_text()) if f.exists() else {}

    def fake_agent(self, ticket, edits, keep_recording=False, probe="select 1 where false"):
        """Pretend the builder made these edits and the tester wrote this probe, with only one round."""
        rec = self.root / "recordings" / ticket
        if keep_recording:
            self.git("apply", str(rec / "build-1.patch"))
        for path, text in edits.items():
            f = self.root / path
            f.write_text(text(f.read_text()) if callable(text) else text)
        self.git("add", "-A")
        patch = self.git("diff", "--cached", "--binary")
        self.git("reset", "-q", "--hard")
        shutil.rmtree(rec, ignore_errors=True)
        rec.mkdir(parents=True)
        (rec / "build-1.patch").write_text(patch)
        (rec / "build-1.json").write_text('{"status": "done", "summary": "All good, trust me."}')
        (rec / "plan-1.json").write_text(json.dumps(
            {"status": "ready", "goal": "g", "changes": [], "assumptions": [], "reason": ""}))
        for n in (1, 2):
            (rec / f"test-{n}.json").write_text(json.dumps({"probes": [{"claim": "it holds", "sql": probe}]}))
        policy = self.root / "policy.yml"
        policy.write_text(policy.read_text().replace("max_rounds: 3", "max_rounds: 1"))


@pytest.fixture
def factory(tmp_path):
    return Factory(tmp_path)


def last_gate(run):
    return run["rounds"][-1]["gates"][-1]


def test_low_risk_ticket_ships_by_itself(factory):
    out, run = factory.run("DATA-101")
    assert run["status"] == "shipped", out
    assert (factory.root / MARTS / "fct_customer_orders.sql").exists()


def test_demo_and_review_commands(factory):
    out = factory.cli("demo")
    assert "shipped to main" in out and "awaiting_approval" in out and "needs_human" in out
    assert "# DATA-102" in factory.cli("review", "DATA-102")
    assert "has not been run yet" in factory.cli("review", "DATA-999")


def test_never_touches_a_repository_further_up(factory):
    inner = factory.root / "inner"
    shutil.copytree(factory.root, inner, ignore=shutil.ignore_patterns(".git", "inner"))
    out = Factory.cli(SimpleNamespace(root=inner), "replay", "DATA-101")
    assert "not its own git repository" in out
    assert "factory/" not in factory.git("branch")


def test_second_ticket_builds_on_the_first(factory):
    factory.run("DATA-102")
    factory.cli("approve", "DATA-102", "--by", "Dana")
    out, run = factory.run("DATA-101")
    assert run["status"] == "shipped", out


def test_risky_ticket_waits_for_a_person(factory):
    out, run = factory.run("DATA-102")
    assert run["status"] == "awaiting_approval", out
    assert "success" not in (factory.root / MARTS / "fct_orders.sql").read_text()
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
    ("policy.yml", "max_rounds: 99\n"),
    ("tickets/DATA-102.yml", "id: DATA-102\n"),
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
    policy = factory.root / "policy.yml"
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
    good = factory.root / "recordings/DATA-102/build-1.patch"
    right = good.read_text()
    factory.fake_agent("DATA-102", {
        MARTS + "fct_orders.sql": lambda s: s.replace("status = 'success'", "status = 'failed'")}, True)
    rec = factory.root / "recordings/DATA-102"
    wrong = (rec / "build-1.patch").read_text()
    (rec / "build-2.json").write_text('{"status": "done", "summary": "Fixed."}')
    factory.git("apply", str(rec / "build-1.patch"))
    factory.git("add", "-A", "dbt_project")
    before = factory.git("write-tree").strip()
    factory.git("checkout", "-q", "HEAD", "--", "dbt_project")
    (rec / "right.patch").write_text(right)
    factory.git("apply", "--index", str(rec / "right.patch"))
    after = factory.git("write-tree").strip()
    factory.git("checkout", "-q", "HEAD", "--", "dbt_project")
    (rec / "build-2.patch").write_text(factory.git("diff", before, after, "--", "dbt_project"))
    assert wrong != right
    policy = factory.root / "policy.yml"
    policy.write_text(policy.read_text().replace("max_rounds: 1", "max_rounds: 2"))
    out, run = factory.run("DATA-102")
    assert run["status"] == "awaiting_approval", out
    assert [r["gates"][-1]["passed"] for r in run["rounds"]] == [False, True]


def test_unlisted_model_change_is_blocked(factory):
    factory.fake_agent("DATA-102", {
        "dbt_project/models/staging/stg_customers.sql": lambda s: s + "where id < 10\n"},
        True)
    out, run = factory.run("DATA-102")
    assert run["status"] == "blocked", out
    assert last_gate(run)["name"] == "Blast radius"


def test_loosened_test_is_called_out_to_the_approver(factory):
    factory.fake_agent("DATA-102", {
        MARTS + "fct_orders.yml": lambda s: s.replace("data_tests: [not_null]", "data_tests: []", 1)}, True)
    out, run = factory.run("DATA-102")
    assert run["status"] == "awaiting_approval", out
    assert any("not_null_fct_orders_amount" in r for r in run["reasons"])


def test_new_failure_in_the_data_becomes_a_draft_ticket(factory):
    out = factory.cli("watch", "--raw", "raw_data_incident")
    tickets = list((factory.root / "tickets").glob("INC-*.yml"))
    assert len(tickets) == 1, out
    assert tickets[0].stem == "INC-ACCEPTED-VALUES-STG-PAYMENTS-PAYMENT-METHOD"
    assert "is a draft" in factory.cli("run", tickets[0].stem)
    assert "Already open" in factory.cli("watch", "--raw", "raw_data_incident")
    assert "All tests pass" in factory.cli("watch")
