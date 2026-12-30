"""Ticket in, reviewed change out."""
import json
import re
import shutil
from pathlib import Path
from types import SimpleNamespace

import yaml

from . import agent, gates
from .agent import snapshot
from .engines import engine
from .util import BOT, Stop, dbt, git, manifest, policy, project, state_dir


def say(text):
    print(text, flush=True)


def load_ticket(ticket_id):
    if not re.fullmatch(r"[A-Z]+-[A-Z0-9-]+", ticket_id):
        raise Stop("Ticket ids look like DATA-101.")
    path = project().root / "factory/tickets" / f"{ticket_id}.yml"
    if not path.exists():
        raise Stop(f"No such ticket: {path}")
    t = yaml.safe_load(path.read_text())
    if t.get("status") != "ready":
        raise Stop(f"{ticket_id} is a draft. A person must fill in done_when and set status: ready.")
    if t.get("id") != ticket_id or not t.get("problem") or not t.get("done_when"):
        raise Stop(f"{ticket_id} needs a matching id, a problem, and at least one done_when check.")
    t["may_change"] = t.get("may_change") or []
    return t


def run_dir(ticket_id):
    return state_dir() / "runs" / ticket_id


def load_run(ticket_id):
    f = run_dir(ticket_id) / "run.json"
    if not f.exists():
        raise Stop(f"{ticket_id} has not been run yet.")
    return json.loads(f.read_text())


def save_run(run):
    run_dir(run["id"]).mkdir(parents=True, exist_ok=True)
    (run_dir(run["id"]) / "run.json").write_text(json.dumps(run, indent=2))


def check_committed():
    if dirty := git("status", "--porcelain", "--", *project().sources):
        raise Stop(f"The dbt project has uncommitted changes. Commit them first.\n{dirty}")


def _run(ticket_id, agent_name="claude", record=False, auto_ship=True):
    ticket, rules, out = load_ticket(ticket_id), policy(), run_dir(ticket_id)
    check_committed()
    tree, branch = state_dir() / "work" / ticket_id, f"factory/{ticket_id}"
    git("worktree", "remove", "--force", str(tree), check=False)
    git("worktree", "prune")
    shutil.rmtree(tree, ignore_errors=True)
    shutil.rmtree(out, ignore_errors=True)
    state = {"id": ticket_id, "title": ticket["title"], "target": git("branch", "--show-current"),
             "base": git("rev-parse", "HEAD"), "branch": branch, "status": "running", "rounds": [], "cost_usd": 0}
    say(f"\n{ticket_id}: {ticket['title']}")
    git("worktree", "add", "-B", branch, str(tree), "HEAD")
    work = tree / project().prefix
    if project().has_packages:
        installed = project().root / project().packages
        if not installed.exists():
            raise Stop("The project's dbt packages are not installed. Run `uv run dbt deps` first.")
        # A copy, so an agent can never reach the installed ones.
        shutil.copytree(installed, work / project().packages, dirs_exist_ok=True)
    save_run(state)

    base = out / "base"
    engine().prepare(base, project().root / rules["raw_data"])
    ok, log = dbt("build", work, base)
    if not ok:
        raise Stop(f"The project does not build before any change, so nothing can be compared.\n{log[-1500:]}")
    if not gates.failed_checks(ticket, base):
        return finish(state, "needs_human", "The ticket checks already pass without any change, so they prove nothing.")

    base_tree = snapshot(work)
    team = agent.Team(ticket_id, work, agent_name, record, rules["session_budget_usd"])
    say("  plan")
    plan = state["plan"] = team.ask("plan", agent.plan_prompt(ticket))
    state["cost_usd"] = round(team.cost, 4)
    if plan["status"] == "needs_human":
        return finish(state, "needs_human", plan["reason"])

    feedback, probes = None, []
    for n in range(1, rules["max_rounds"] + 1):
        say(f"  round {n}: build")
        result = team.ask("build", agent.build_prompt(ticket, plan, feedback))
        after = snapshot(work)
        this = {"n": n, **result, "gates": []}
        state["rounds"].append(this)
        state["cost_usd"] = round(team.cost, 4)
        if result["status"] == "needs_human":
            return finish(state, "needs_human", result["summary"])

        stat = git("diff", "--numstat", "--no-renames", "--no-relative", base_tree, after).splitlines()
        ctx = SimpleNamespace(
            ticket=ticket, policy=rules, work=work, base=base, new=out / f"round-{n}", diff=[], plan=plan,
            team=team, probes=probes, patch=git("diff", base_tree, after),
            changed=[inside(line.split("\t")[2]) for line in stat],
            lines=sum(int(x) for line in stat for x in line.split("\t")[:2] if x.isdigit()))
        engine().prepare(ctx.new, project().root / rules["raw_data"])
        feedback = None
        for name, gate in gates.GATES:
            try:
                passed, detail = gate(ctx)
            except gates.NeedsHuman as e:
                state["cost_usd"] = round(team.cost, 4)
                return finish(state, "needs_human", str(e))
            this["gates"].append({"name": name, "passed": passed, "detail": detail})
            say(f"    {'pass' if passed else 'FAIL'}  {name}: {detail.splitlines()[0]}")
            if not passed:
                feedback = f"{name}:\n{detail}"
                break
        state.update(cost_usd=round(team.cost, 4), probes=probes)
        save_run(state)
        if not feedback:
            break
    else:
        return finish(state, "blocked", f"Still failing after {n} rounds. Last failure: {feedback}")

    if project().has_packages:
        git("rm", "-rq", "--cached", "--ignore-unmatch", project().packages, cwd=work)
    git(*BOT, "commit", "--no-verify", "-m", f"{ticket_id}: {ticket['title']}", cwd=work)
    state.update(commit=git("rev-parse", "HEAD", cwd=work), diff=ctx.diff, reasons=gates.approval_reasons(ctx))
    if state["reasons"]:
        return finish(state, "awaiting_approval", "; ".join(state["reasons"]))
    finish(state, "ready", "Low risk: only adds new things")
    return ship(ticket_id) if auto_ship else state


def inside(path):
    """A path in the repository as seen from the dbt project. Anything outside it matches no allowed path."""
    prefix = project().prefix
    if not prefix:
        return path
    return path.removeprefix(prefix + "/") if path.startswith(prefix + "/") else f"../{path}"


def run(ticket_id, *args, **kwargs):
    try:
        return _run(ticket_id, *args, **kwargs)
    except Stop as e:
        # Never leave a run marked "running" after it stopped.
        f = run_dir(ticket_id) / "run.json"
        if f.exists() and (state := load_run(ticket_id))["status"] == "running":
            finish(state, "error", str(e))
        raise
    finally:
        # The review page is already written, so the tables built for it are no longer needed.
        if run_dir(ticket_id).exists():
            engine().clean(run_dir(ticket_id))


def finish(state, status, note):
    state.update(status=status, note=note, usage=engine().usage())
    save_run(state)
    (run_dir(state["id"]) / "review.md").write_text(review(state))
    say(f"  -> {status}: {note}")
    if status == "awaiting_approval":
        say(f"     read it: uv run factory review {state['id']}")
        say(f"     then: uv run factory approve {state['id']} --by YOU")
    return state


def review(s):
    """One page with what a reviewer needs to decide."""
    md = [f"# {s['id']}: {s['title']}", "", f"**{s['status']}**: {s['note']}", ""]
    if plan := s.get("plan"):
        md += ["## Plan", "", plan["goal"], "", agent.bullets(plan["changes"]), "", "Taken for granted:", "",
               agent.bullets(plan["assumptions"]), ""]
    if s["rounds"]:
        last = s["rounds"][-1]
        md += ["## What the builder says it did", "", last["summary"], "", f"Rounds: {len(s['rounds'])}", ""]
        if last["gates"]:
            md += ["## Checks", "", "| Check | Result | Detail |", "|---|---|---|"]
            md += [f"| {g['name']} | {'pass' if g['passed'] else 'FAIL'} | "
                   f"{g['detail'].splitlines()[0].replace('|', '/')} |" for g in last["gates"]] + [""]
    if s.get("probes"):
        md += ["## What the tester tried", "", "The factory ran each query itself.", ""]
        for p in s["probes"]:
            md += [f"- {'Holds' if not p['wrong'] else 'BROKEN'}: {p['claim']}"]
        md += [""]
    if s.get("diff"):
        md += ["## Data that changes", "", "| Model | Rows before | Rows after | Rows changed | Columns added | Columns removed |",
               "|---|---|---|---|---|---|"]
        md += [f"| {d['model']} | " + (" | ".join(
            str(", ".join(v) or "none") if isinstance(v, list) else str(v)
            for v in list(d.values())[1:]) if not d.get("removed") else "removed | | | |") + " |" for d in s["diff"]] + [""]
    if s.get("commit"):
        md += ["## Code", "", "```diff", git("diff", s["base"], s["commit"]), "```", ""]
    return "\n".join(md)


def read_review(ticket_id):
    load_run(ticket_id)
    f = run_dir(ticket_id) / "review.md"
    if not f.exists():
        raise Stop(f"{ticket_id} has no review page, because its run did not finish.")
    return f.read_text()


def approve(ticket_id, by):
    s = load_run(ticket_id)
    if s["status"] != "awaiting_approval":
        raise Stop(f"{ticket_id} is {s['status']}, so there is nothing to approve.")
    s.update(status="ready", approved_by=by, approved_commit=s["commit"])
    save_run(s)
    say(f"{ticket_id} approved by {by}")
    return ship(ticket_id)


def ship(ticket_id):
    """Merge exactly the commit that was checked, onto exactly the code it was checked against."""
    s = load_run(ticket_id)
    if s["status"] != "ready":
        raise Stop(f"{ticket_id} is {s['status']}, not ready to ship.")
    if s["reasons"] and s.get("approved_commit") != s["commit"]:
        raise Stop("This change needs an approval for its current commit.")
    if git("rev-parse", s["branch"]) != s["commit"]:
        raise Stop("The branch moved after the checks ran. Run the ticket again.")
    if git("branch", "--show-current") != s["target"] or git("rev-parse", "HEAD") != s["base"]:
        raise Stop(f"{s['target']} moved after the checks ran. Run the ticket again.")
    check_committed()
    message = f"Ship {ticket_id}: {s['title']}" + (f"\n\nApproved-by: {s['approved_by']}" if s.get("approved_by") else "")
    git(*BOT, "merge", "--no-ff", "-m", message, s["commit"])
    git("worktree", "remove", "--force", str(state_dir() / "work" / ticket_id), check=False)
    s["status"] = "shipped"
    save_run(s)
    prod = state_dir() / "prod"
    engine().prepare(prod, project().root / policy()["raw_data"])
    ok, log = dbt("build", project().root, prod)
    say(f"  -> shipped to {s['target']}; production build {'passed' if ok else 'FAILED'}")
    if not ok:
        raise Stop(log[-2000:])
    return s


def watch(raw=None):
    """Run today's data through the shipped models. Each failing test becomes a draft ticket."""
    out = state_dir() / "watch"
    if raw and engine().name != "DuckDB":
        raise Stop("--raw only works with DuckDB. On Athena, watch reads the raw schema.")
    engine().prepare(out, project().root / (raw or policy()["raw_data"]))
    (out / "target/run_results.json").unlink(missing_ok=True)
    ok, log = dbt("build", project().root, out)
    if ok:
        say("All tests pass on the new data.")
        return []
    results = out / "target/run_results.json"
    if not results.exists():
        raise Stop(f"dbt could not start.\n{log[-1500:]}")
    created, nodes = [], manifest(out)["nodes"]
    for r in json.loads(results.read_text())["results"]:
        if r["status"] not in ("fail", "error"):
            continue
        node = nodes.get(r["unique_id"], {})
        if node.get("test_metadata") and node.get("attached_node"):
            name = " ".join(filter(None, [node["test_metadata"]["name"], node["attached_node"].split(".")[-1],
                                          node.get("column_name")]))
        else:
            name = r["unique_id"].split(".")[2]
        ticket_id = "INC-" + re.sub(r"[^A-Z0-9]+", "-", name.upper()).strip("-")
        path = project().root / "factory/tickets" / f"{ticket_id}.yml"
        if path.exists():
            say(f"Already open: {path.relative_to(project().root)}")
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump({
            "id": ticket_id, "title": f"{name} fails on new data", "type": "incident", "status": "draft",
            "problem": f"dbt reported: {r['message']}\nDecide whether the data or the model is wrong.",
            "may_change": [], "done_when": []}, sort_keys=False, allow_unicode=True))
        created.append(ticket_id)
        say(f"New draft ticket: {path.relative_to(project().root)}")
    return created


def load_raw():
    if engine().name == "DuckDB":
        raise Stop("DuckDB loads the CSV files by itself on every run.")
    for line in engine().load_raw(project().root / policy()["raw_data"], state_dir() / "load"):
        say(f"  {line}")


def status():
    rows = [json.loads(f.read_text()) for f in sorted((state_dir() / "runs").glob("*/run.json"))]
    for s in rows:
        say(f"{s['id']:<10} {s['status']:<18} rounds {len(s['rounds'])}  cost ${s['cost_usd']:.2f}  {s['title']}")
    if not rows:
        say("Nothing has run yet.")


def init():
    """Add the factory's files to this dbt project. Files that exist are left alone."""
    root, templates = project().root, Path(__file__).parent / "templates"
    for name, target in {"policy.yml": "factory/policy.yml", "agent_rules.md": "factory/agent_rules.md",
                         "EXAMPLE-1.yml": "factory/tickets/EXAMPLE-1.yml", "sqlfluff": ".sqlfluff"}.items():
        f = root / target
        if f.exists():
            say(f"  kept     {target}")
            continue
        f.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(templates / name, f)
        say(f"  created  {target}")
    say("Read factory/policy.yml and factory/agent_rules.md, make them yours, and commit them.")
