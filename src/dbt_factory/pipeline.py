"""Ticket in, reviewed change out."""
import hashlib
import json
import re
import shutil
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import yaml

from . import agent, gates
from .agent import snapshot
from .engines import engine, using_sample
from .sample import make as make_sample
from .util import BOT, OverBudget, Stop, dbt, dbt_results, git, manifest, policy, project, settings, state_dir


def say(text):
    print(text, flush=True)


def load_ticket(ticket_id, decision=None):
    if not re.fullmatch(r"[A-Z]+-[A-Z0-9-]+", ticket_id):
        raise Stop("Ticket ids look like DATA-101.")
    path = project().root / "factory/tickets" / f"{ticket_id}.yml"
    if not path.exists():
        raise Stop(f"No such ticket: {path}")
    t = yaml.safe_load(path.read_text())
    if decision:
        t["decision"] = "\n".join(filter(None, [t.get("decision"), decision]))
    if t.get("status") != "ready":
        raise Stop(f"{ticket_id} is a draft. A person must fill it in and set status: ready.")
    if t.get("fixes") and not t.get("decision"):
        raise Stop(f"{ticket_id} needs a decision: say what the right behaviour is for the new data. "
                   "If the data itself is wrong, fix it at its source instead.")
    if t.get("id") != ticket_id or not t.get("problem") or not (t.get("done_when") or t.get("fixes")):
        raise Stop(f"{ticket_id} needs a matching id, a problem, and at least one done_when check.")
    if settled := answers(ticket_id, t.get("questions") or []):
        t["problem"] = f"{t['problem'].rstrip()}\n\nSettled by a person:\n{settled}"
    t["done_when"] = t.get("done_when") or []
    t["may_change"] = t.get("may_change") or []
    return t


def answers(ticket_id, questions):
    """What a person answered, for the agents. The answers that were only possible are left out."""
    settled = []
    for q in questions:
        q = q if isinstance(q, dict) else {"question": q}
        answer = q.get("answer")
        if isinstance(answer, bool):  # YAML reads a bare yes or no this way
            answer = "yes" if answer else "no"
        answer = "" if answer is None else " ".join(str(answer).split())
        if not answer or not q.get("question"):
            raise Stop(f"{ticket_id} has a question without an answer: {q.get('question')}\n"
                       "Write it under answer, or delete the question if it no longer matters.")
        settled.append(f"{q['question']} {answer}")
    return agent.bullets(settled) if settled else ""


def run_dir(ticket_id):
    return state_dir() / "runs" / ticket_id


def load_run(ticket_id):
    f = run_dir(ticket_id) / "run.json"
    if not f.exists():
        raise Stop(f"{ticket_id} has not been run yet.")
    return json.loads(f.read_text())


def save_run(run):
    run_dir(run["id"]).mkdir(parents=True, exist_ok=True)
    # Swapped in whole, because an app may be reading it while the run goes on.
    f = run_dir(run["id"]) / "run.json"
    draft = f.with_suffix(".tmp")
    draft.write_text(json.dumps(run, indent=2))
    draft.replace(f)


def step(run, name, **more):
    """Save what the run is doing now: prepare, plan, build, test (the checks) or verify (the independent test)."""
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    run.setdefault("started_at", now)
    run["step"] = {"name": name, **more, "started_at": now}
    save_run(run)


def check_committed():
    if dirty := git("status", "--porcelain", "--", *project().sources):
        raise Stop(f"The dbt project has uncommitted changes. Commit them first.\n{dirty}")


def _run(ticket_id, agent_name="claude", record=False, auto_ship=True, decision=None, budget=None, saved=None):
    ticket, rules, out = load_ticket(ticket_id, decision), policy(), run_dir(ticket_id)
    if ticket.get("raw_data") and engine().name != "DuckDB" and Path(ticket["raw_data"]) != Path(rules["raw_data"]):
        raise Stop(f"{ticket_id} has its own raw_data folder. That only works with DuckDB: elsewhere a run reads the raw schema.")
    engine()  # stops here on a bad setting, before the run is saved as running
    check_committed()
    tree, branch = state_dir() / "work" / ticket_id, f"factory/{ticket_id}"
    git("worktree", "remove", "--force", str(tree), check=False)
    git("worktree", "prune")
    shutil.rmtree(tree, ignore_errors=True)
    shutil.rmtree(out, ignore_errors=True)
    state = {"id": ticket_id, "title": ticket["title"], "target": git("branch", "--show-current"),
             "base": git("rev-parse", "HEAD"), "branch": branch, "status": "running", "rounds": [], "cost_usd": 0}
    if ticket.get("decision"):
        state["decision"] = ticket["decision"]
    say(f"\n{ticket_id}: {ticket['title']}")
    git("worktree", "add", "-B", branch, str(tree), "HEAD")
    work = tree / project().prefix
    if project().has_packages:
        installed = project().root / project().packages
        if not installed.exists():
            raise Stop("The project's dbt packages are not installed. Run `uv run dbt deps` first.")
        # A copy, so an agent can never reach the installed ones.
        shutil.copytree(installed, work / project().packages, dirs_exist_ok=True)
    step(state, "prepare")

    usual = project().root / rules["raw_data"]
    raw = project().root / (ticket.get("raw_data") or rules["raw_data"])
    base, usual_base, before = out / "base", None, None
    # An incident is about rows that failed today, and the sample may not hold them.
    engine().sampled = engine().has_sample and not ticket.get("fixes")
    engine().prepare(base, raw)
    if ticket.get("fixes"):
        # The project is expected to fail on this data. The change must fix that and make nothing else worse.
        before, log = gates.run_all(work, base)
        if before is None:
            raise Stop(f"dbt could not start before any change.\n{log[-1500:]}")
        if not before.get(ticket["fixes"], {}).get("bad"):
            return finish(state, "needs_human", f"The check this ticket fixes ({ticket['fixes']}) does not fail on {raw}, "
                                                "so a change would prove nothing.")
    else:
        build_before(work, base)
    gates.check_base(base)
    if engine().sampled and not gates.failed_checks(ticket, base):
        say("  The ticket checks pass on the sample, so this run uses all data.")
        engine().sampled = False
        engine().prepare(base, raw)
        build_before(work, base)
    if raw.resolve() != usual.resolve():
        usual_base = out / "usual-base"
        engine().prepare(usual_base, usual)
        build_before(work, usual_base)
    if not before and not gates.failed_checks(ticket, base):
        return finish(state, "needs_human", "The ticket checks already pass without any change, so they prove nothing.")

    base_tree = snapshot(work)
    if saved:
        # Answers only fit the ticket and the rules they were given for. The files are checked for each answer.
        asked = json.dumps([ticket, rules, settings("agent_rules.md"), engine().sampled], sort_keys=True, default=str)
        saved = Path(saved).resolve() / hashlib.sha256(asked.encode()).hexdigest()[:12]
    team = agent.Team(ticket_id, work, agent_name, record, rules["session_budget_usd"], budget, saved)
    say("  plan")
    step(state, "plan")
    plan = state["plan"] = team.ask("plan", agent.plan_prompt(ticket))
    state["cost_usd"] = round(team.cost, 4)
    save_run(state)
    if plan["status"] == "needs_human":
        return finish(state, "needs_human", plan["reason"])

    feedback, probes = None, []
    for n in range(1, rules["max_rounds"] + 1):
        say(f"  round {n}: build")
        step(state, "build", round=n)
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
            before=before, usual_base=usual_base,
            team=team, probes=probes, raw=raw, original=lambda: original(ticket_id, state["base"]), patch=git("diff", base_tree, after),
            changed=[inside(line.split("\t")[2]) for line in stat],
            lines=sum(int(x) for line in stat for x in line.split("\t")[:2] if x.isdigit()))
        engine().prepare(ctx.new, raw)
        if usual_base:
            engine().prepare(ctx.new / "usual", usual)
        feedback = None
        for name, gate in gates.GATES + ([("All data", gates.full_data)] if engine().sampled else []):
            step(state, "verify" if gate is gates.independent_test else "test", round=n, check=name)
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
    state.update(commit=git("rev-parse", "HEAD", cwd=work), diff=ctx.diff, new_models=ctx.new_models,
                 reasons=gates.approval_reasons(ctx))
    if state["reasons"]:
        return finish(state, "awaiting_approval", "; ".join(state["reasons"]))
    finish(state, "ready", "Low risk: only adds new things")
    return ship(ticket_id) if auto_ship else state


def build_before(work, out):
    ok, log = dbt("build", work, out)
    if not ok:
        raise Stop(f"The project does not build before any change, so nothing can be compared.\n{log[-1500:]}")


def inside(path):
    """A path in the repository as seen from the dbt project. Anything outside it matches no allowed path."""
    prefix = project().prefix
    if not prefix:
        return path
    return path.removeprefix(prefix + "/") if path.startswith(prefix + "/") else f"../{path}"


@contextmanager
def original(ticket_id, commit):
    """The project as it was before the change, in a folder of its own."""
    tree = state_dir() / "work" / f"{ticket_id}-base"
    git("worktree", "remove", "--force", str(tree), check=False)
    shutil.rmtree(tree, ignore_errors=True)
    git("worktree", "prune")
    git("worktree", "add", "--detach", str(tree), commit)
    try:
        if project().has_packages:
            shutil.copytree(project().root / project().packages, tree / project().prefix / project().packages, dirs_exist_ok=True)
        yield tree / project().prefix
    finally:
        git("worktree", "remove", "--force", str(tree), check=False)


def run(ticket_id, *args, **kwargs):
    try:
        with using_sample(True):  # a run may still choose all data
            return _run(ticket_id, *args, **kwargs)
    except BaseException as e:
        # Never leave a run marked "running" after it stopped, whatever stopped it. Ctrl-C counts too.
        f = run_dir(ticket_id) / "run.json"
        if f.exists() and (state := load_run(ticket_id))["status"] == "running":
            finish(state, "blocked" if isinstance(e, OverBudget) else "error", str(e) or type(e).__name__)
        raise
    finally:
        # The review page is already written, so the tables built for it are no longer needed.
        if run_dir(ticket_id).exists():
            engine().clean(run_dir(ticket_id))


def finish(state, status, note):
    state.pop("step", None)
    state.update(status=status, note=note, usage=engine().usage(),
                 finished_at=datetime.now(timezone.utc).isoformat(timespec="seconds"))
    save_run(state)
    write_review(state)
    say(f"  -> {status}: {note}")
    if status == "awaiting_approval":
        say(f"     read it: uv run factory review {state['id']}")
        say(f"     then: uv run factory approve {state['id']} --by YOU")
    return state


def write_review(state):
    (run_dir(state["id"]) / "review.md").write_text(review(state))


def review(s):
    """One page with what a reviewer needs to decide."""
    md = [f"# {s['id']}: {s['title']}", "", f"**{s['status']}**: {s['note']}", ""]
    if s.get("decision"):
        md += ["## What a person decided", "", s["decision"], ""]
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
        for d in s["diff"]:
            name = d["model"] + (f" ({d['data']})" if d.get("data") else "")
            if d.get("removed"):
                md += [f"| {name} | removed | | | | |"]
                continue
            md += [f"| {name} | {'could not be built' if d.get('not_built_before') else d['rows_before']} | {d['rows_after']} | "
                   f"{d['rows_changed']} | {', '.join(d['columns_added']) or 'none'} | {', '.join(d['columns_removed']) or 'none'} |"]
        md += [""]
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
    s.update(status="ready", approved_by=by, approved_commit=s["commit"], note=f"Approved by {by}: {s['note']}")
    save_run(s)
    write_review(s)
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
    checked = s["note"]
    s.update(status="shipped", note=f"Merged into {s['target']}. {checked}")
    save_run(s)
    write_review(s)
    prod = state_dir() / "prod"
    with using_sample(False):
        engine().prepare(prod, project().root / policy()["raw_data"])
        ok, log = dbt("build", project().root, prod)
    built = f"production build {'passed' if ok else 'FAILED'}"
    s["note"] = f"Merged into {s['target']}, {built}. {checked}"
    save_run(s)
    write_review(s)
    say(f"  -> shipped to {s['target']}; {built}")
    if not ok:
        raise Stop(log[-2000:])
    return s


def watch(raw=None):
    """Run today's data through the shipped models. Each failing test becomes a draft ticket."""
    out = state_dir() / "watch"
    if raw and engine().name != "DuckDB":
        raise Stop("--raw only works with DuckDB. Elsewhere, watch reads the raw schema.")
    folder = (project().root / (raw or policy()["raw_data"])).resolve()
    engine().prepare(out, folder)
    (out / "target/run_results.json").unlink(missing_ok=True)
    ok, log = dbt("build", project().root, out)
    if ok:
        say("All tests pass on the new data.")
        return []
    results = dbt_results(out)
    if results is None:
        raise Stop(f"dbt could not start.\n{log[-1500:]}")
    created, nodes = [], manifest(out)["nodes"]
    for r in results:
        if r["status"] not in ("fail", "error"):
            continue
        name = gates.check_name(r["unique_id"], nodes.get(r["unique_id"], {}))
        ticket_id = "INC-" + re.sub(r"[^A-Z0-9]+", "-", name.upper()).strip("-")
        path = project().root / "factory/tickets" / f"{ticket_id}.yml"
        if path.exists():
            say(f"Already open: {path.relative_to(project().root)}")
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(yaml.safe_dump({
            "id": ticket_id, "title": f"{name} fails on new data", "type": "incident", "status": "draft",
            "problem": f"The dbt check `{name}` fails on new raw data. dbt reported: {r['message']}",
            "fixes": name,
            "raw_data": str(folder.relative_to(project().root) if folder.is_relative_to(project().root) else folder),
            "decision": "", "may_change": [], "done_when": []}, sort_keys=False, allow_unicode=True))
        created.append(ticket_id)
        say(f"New draft ticket: {path.relative_to(project().root)}")
    if created:
        say("If the data is wrong, fix it at its source and delete the ticket. If the models are wrong, write the\n"
            "right behaviour under decision, list the models whose data may change, and set status: ready.")
    return created


def load_raw():
    if engine().name == "DuckDB":
        raise Stop("DuckDB loads the CSV files by itself on every run.")
    for line in engine().load_raw(project().root / policy()["raw_data"], state_dir() / "load"):
        say(f"  {line}")


def sample():
    """Fill the sample schemas from the raw tables, with personal data masked."""
    if not engine().has_sample:
        raise Stop("Set `sample` under engine in factory/policy.yml first. It works with Postgres for now.")
    out = state_dir() / "drafts/sample"
    engine().prepare(out, project().root / policy()["raw_data"])
    say(f"{engine().name}: choosing rows")
    make_sample(out, say)
    say("Runs now use the sample, and look at all data once before a change is ready.")


def check():
    """Sign in, look at the raw schemas, then build and remove the project once. Costs no Claude session."""
    db, out = engine(), state_dir() / "drafts/check"
    say(f"{db.name}: connecting")
    db.prepare(out, project().root / policy()["raw_data"])
    try:
        tables = {(s, t) for s, t, *_ in db.columns(out) if s in db.sources}
        for name, real in db.sources.items():
            say(f"  {name}.*{f' is {real}' if real != name else ''}: {sum(s == name for s, _ in tables)} tables")
        build_before(project().root, out)
        gates.check_base(out)
    finally:
        db.clean(out)
    say("The project builds, and its SQL can be checked. Ready to run tickets.")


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
