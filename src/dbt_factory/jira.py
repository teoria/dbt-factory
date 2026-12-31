"""Jira text in, draft ticket out. A person still has to read the draft and mark it ready."""
import re
import shutil

import yaml

from . import agent
from .engines import engine, using_sample
from .gates import models, query, table_list
from .util import Stop, dbt, git, policy, project, state_dir

KEY = r"[A-Z]+-\d+"


class Yaml(yaml.SafeDumper):
    """Writes long text the way a person would, so the draft is easy to read and edit."""


def _text(dumper, value):
    style = "|" if "\n" in value else ">" if len(value) > 90 else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", value, style=style)


Yaml.add_representer(str, _text)


def tidy(text):
    """YAML can only show text as a block when it has no tabs and no spaces at the end of a line."""
    return "\n".join(line.rstrip() for line in text.expandtabs(4).strip().splitlines())


def find_id(text):
    """The issue key from the first line only. Keys further down usually belong to linked issues."""
    first = text.strip().splitlines()[0].strip()
    if m := re.match(rf"(?:Key:\s*)?\[?({KEY})\b", first) or re.search(rf"/\s*({KEY})$", first):
        return m[1]
    raise Stop("The first line has no issue key such as DATA-104. Add one with --id DATA-104.")


@using_sample(True)
def convert(text, ticket_id=None, agent_name="claude", record=False):
    """Write factory/tickets/<id>.yml from the text of a Jira issue. It is always a draft."""
    if not text.strip():
        raise Stop("There is no Jira text to convert.")
    ticket_id = ticket_id or find_id(text)
    if not re.fullmatch(KEY, ticket_id):
        raise Stop("Ticket ids look like DATA-101.")
    path = project().root / "factory/tickets" / f"{ticket_id}.yml"
    if path.exists():
        raise Stop(f"{path.relative_to(project().root)} already exists. Delete it first to convert again.")
    rules = policy()

    print(f"{ticket_id}: reading the project", flush=True)
    tree, out = state_dir() / "work" / f"{ticket_id}-draft", state_dir() / "drafts" / ticket_id
    remove(tree)
    # A copy of the last commit, so the agent sees no uncommitted files.
    git("worktree", "add", "--detach", str(tree), "HEAD")
    try:
        work = tree / project().prefix
        if (installed := project().root / project().packages).exists():
            shutil.copytree(installed, work / project().packages, dirs_exist_ok=True)
        engine().prepare(out, project().root / rules["raw_data"])
        ok, log = dbt("build", work, out)
        if not ok:
            raise Stop(f"The project does not build, so the checks cannot be tried.\n{log[-1500:]}")
        team = agent.Team(ticket_id, work, agent_name, record, rules["session_budget_usd"])
        print("  writing the draft", flush=True)
        draft = team.ask("jira", agent.jira_prompt(text, table_list(out)))
        known = models(out)
        # Tried here, because the tables are gone once the draft is written.
        tried = [f"{c['text']}: {try_check(tidy(c['sql']), out)}" for c in draft["done_when"]]
    finally:
        remove(tree)
        engine().clean(out)

    questions = [question(q) for q in draft["questions"]]
    for name in draft["may_change"]:
        if name not in known:
            questions.append(question(f"The draft listed {name} under may_change, but there is no such model. Which one is it?"))
    ticket = {"id": ticket_id, "title": " ".join(draft["title"].split()), "type": draft["type"], "status": "draft",
              "problem": tidy(draft["problem"]), "may_change": [n for n in draft["may_change"] if n in known],
              "done_when": [{"text": " ".join(c["text"].split()), "sql": tidy(c["sql"])} for c in draft["done_when"]]}
    if questions:
        ticket["questions"] = questions

    notes = ["Drafted from Jira text. Read it all, above all the SQL, then set status to ready.", ""]
    if questions:
        notes += ["Jira does not answer these. Write each answer under questions, at the end of this file. The checks follow",
                  "the first of the possible answers, so another answer may need another check:",
                  *bullets(q["question"] for q in questions), ""]
    notes += ["The checks, tried on today's data (a check should fail until the work is done):",
              *bullets(tried or ["There are none. Add at least one under done_when."])]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"# {n}".rstrip() + "\n" for n in notes)
                    + yaml.dump(ticket, Dumper=Yaml, sort_keys=False, allow_unicode=True, width=100))
    print("\n".join(["", *notes, "", f"New draft ticket: {path.relative_to(project().root)}  (cost ${team.cost:.2f})"]),
          flush=True)
    return ticket


def question(q):
    """A question with its possible answers, and an empty place for the real one."""
    # Older recordings hold plain text.
    q = {"question": q, "answers": []} if isinstance(q, str) else q
    return {"question": " ".join(q["question"].split()),
            "answers": [{k: " ".join(a[k].split()) for k in ("answer", "changes")} for a in q["answers"]], "answer": ""}


def bullets(items):
    # One line each: anything after a line break would leave the YAML comment.
    return [f"- {' '.join(str(i).split())}" for i in items]


def remove(tree):
    git("worktree", "remove", "--force", str(tree), check=False)
    shutil.rmtree(tree, ignore_errors=True)
    git("worktree", "prune")


def try_check(sql, out):
    try:
        _, rows = query(out, sql, 1)
    except engine().Error as e:
        return f"cannot run yet, which is normal if this ticket adds what is missing. {str(e).splitlines()[0]}"
    if not rows and engine().sampled:
        return "passes on the sample, which may not hold the rows this is about. The run will look at all data"
    return "fails today, as it should" if rows else "ALREADY PASSES, so it proves nothing unless it guards against a side effect"
