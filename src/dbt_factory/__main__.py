"""The `factory` command: uv run factory --help"""
import argparse
import json
import os
import signal
import sys
from pathlib import Path

from . import ask, jira, pipeline
from .util import Stop


def jira_text(file):
    if file:
        try:
            return Path(file).read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as e:
            raise Stop(f"Cannot read {file} as text: {e}")
    if sys.stdin.isatty():
        print("Paste the Jira text, then press Enter and Ctrl-D.", file=sys.stderr, flush=True)
    return sys.stdin.read()


def as_json(value):
    return json.dumps(value, ensure_ascii=False, default=str)


def answer(o):
    found = ask.ask(o.question, o.sample, o.local)
    if o.json:
        return print(as_json(found), flush=True)
    print("\n".join(filter(None, [found["note"], "", found["sql"]])), flush=True)
    if not found["sql"]:
        return
    if size := found["estimate"]:
        parts = [f"{size['rows']} rows"] * ("rows" in size) + [f"{size['mb']} MB"] * ("mb" in size)
        amount = "about " + ", ".join(parts) if parts else "size not known before it runs"
        print(f"\nReads {', '.join(size['tables']) or 'no table'}: {amount}", flush=True)
    if sys.stdin.isatty() and input("\nRun it? [y/N] ").strip().lower() == "y":
        print(ask.show(ask.query(found["sql"], o.sample)), flush=True)


def main():
    p = argparse.ArgumentParser(prog="factory", description="Turn data tickets into checked dbt changes.")
    sub = p.add_subparsers(dest="cmd", required=True, metavar="COMMAND")

    def command(name, text, ticket=True):
        c = sub.add_parser(name, help=text, description=text)
        if ticket:
            c.add_argument("ticket", metavar="TICKET", help="for example DATA-101")
        return c

    command("init", "add the factory's files to this dbt project", ticket=False)
    c = command("from-jira", "turn the text of a Jira issue into a draft ticket", ticket=False)
    c.add_argument("file", nargs="?", metavar="FILE", help="a text file; leave it out to paste or pipe the text")
    c.add_argument("--id", metavar="TICKET", help="the issue key, if it is not on the first line")
    c.add_argument("--agent", choices=["claude", "replay"], default="claude")
    c.add_argument("--record", action="store_true", help="save the session so it can be replayed")
    c = command("run", "work on a ticket with Claude")
    c.add_argument("--agent", choices=["claude", "replay"], default="claude")
    c.add_argument("--record", action="store_true", help="save the sessions so they can be replayed")
    c.add_argument("--no-ship", action="store_true", help="stop before shipping a low-risk change")
    c.add_argument("--decision", metavar="TEXT", help="your answer to what stopped the last run")
    c.add_argument("--max-usd", type=float, metavar="USD", help="spending cap for the whole ticket")
    c.add_argument("--resume", metavar="FOLDER", help="save paid answers here, and reuse the ones already there")
    c = command("replay", "replay a recorded ticket, for free")
    c.add_argument("--no-ship", action="store_true", help="stop before shipping a low-risk change")
    command("review", "show what an approver needs to know")
    c = command("approve", "approve a waiting change and ship it")
    c.add_argument("--by", required=True, metavar="NAME", help="who approves")
    command("ship", "ship a change that is ready")
    c = command("watch", "test new raw data and open draft tickets for failures", ticket=False)
    c.add_argument("--raw", metavar="FOLDER", help="a folder of CSV files, if not the one in policy.yml")
    command("load-raw", "copy the raw CSV files to the warehouse, once (not for DuckDB)", ticket=False)
    command("sample", "copy a small, masked part of the raw tables, for runs to build on", ticket=False)
    command("check", "test the warehouse connection and build the project once", ticket=False)
    c = command("tables", "list the raw tables and the shipped models, with their columns", ticket=False)
    c.add_argument("--sample", action="store_true", help="look at the sample")
    c.add_argument("--json", action="store_true", help="for other programs")
    c = command("ask", "turn a question into SQL and show what it would read, without running it", ticket=False)
    c.add_argument("question")
    c.add_argument("--local", action="store_true", help="use the model in FACTORY_LOCAL_MODEL, on this computer")
    c.add_argument("--sample", action="store_true", help="ask about the sample")
    c.add_argument("--json", action="store_true", help="for other programs")
    c = command("query", "run one read-only SELECT", ticket=False)
    c.add_argument("sql", nargs="?", help="leave it out to pipe the SQL")
    c.add_argument("--rows", type=int, default=ask.ROWS, help=f"most rows to return, {ask.ROWS} by default")
    c.add_argument("--seconds", type=int, default=ask.SECONDS, help=f"stop after this time, {ask.SECONDS} by default")
    c.add_argument("--sample", action="store_true", help="query the sample")
    c.add_argument("--json", action="store_true", help="for other programs")
    command("status", "list every run", ticket=False)
    command("airflow-dag", "print an Airflow DAG that runs tickets and opens pull requests", ticket=False)

    o = p.parse_args()
    # A server stops a job with SIGTERM. Leave the way Ctrl-C does, so the run still cleans up after itself.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit("Stopped: told to stop from outside."))
    try:
        match o.cmd:
            case "init":
                pipeline.init()
            case "from-jira":
                jira.convert(jira_text(o.file), o.id, o.agent, o.record)
            case "run":
                # The recorded answers and the saved ones are two different things; mixing them would confuse both.
                if o.resume and (o.record or o.agent != "claude"):
                    raise Stop("--resume only works with live answers, and not together with --record.")
                pipeline.run(o.ticket, o.agent, o.record, not o.no_ship, o.decision, o.max_usd, o.resume)
            case "replay":
                pipeline.run(o.ticket, "replay", auto_ship=not o.no_ship)
            case "review":
                print(pipeline.read_review(o.ticket), flush=True)
            case "approve":
                pipeline.approve(o.ticket, o.by)
            case "ship":
                pipeline.ship(o.ticket)
            case "watch":
                pipeline.watch(o.raw)
            case "load-raw":
                pipeline.load_raw()
            case "sample":
                pipeline.sample()
            case "check":
                pipeline.check()
            case "tables":
                found = ask.tables(o.sample)
                print(as_json({"tables": found}) if o.json else
                      "\n".join(f"{t['table']} ({', '.join(c['name'] for c in t['columns'])})" for t in found), flush=True)
            case "ask":
                answer(o)
            case "query":
                if min(o.rows, o.seconds) < 1:
                    raise Stop("--rows and --seconds must be above 0.")
                found = ask.query(o.sql or sys.stdin.read(), o.sample, o.rows, o.seconds)
                print(as_json(found) if o.json else ask.show(found), flush=True)
            case "airflow-dag":
                print((Path(__file__).parent / "templates/airflow_dag.py").read_text(), end="")
            case "status":
                pipeline.status()
    except Stop as e:
        if getattr(o, "json", False):
            print(as_json({"error": str(e)}), flush=True)
            sys.exit(1)
        sys.exit(f"Stopped: {e}")
    except BrokenPipeError:
        # The reader closed early, as `| head` does. Keep Python from complaining again at exit.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())


if __name__ == "__main__":
    main()
