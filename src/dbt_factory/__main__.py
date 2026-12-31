"""The `factory` command: uv run factory --help"""
import argparse
import os
import sys
from pathlib import Path

from . import jira, pipeline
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
    command("status", "list every run", ticket=False)

    o = p.parse_args()
    try:
        match o.cmd:
            case "init":
                pipeline.init()
            case "from-jira":
                jira.convert(jira_text(o.file), o.id, o.agent, o.record)
            case "run":
                pipeline.run(o.ticket, o.agent, o.record, not o.no_ship)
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
            case "status":
                pipeline.status()
    except Stop as e:
        sys.exit(f"Stopped: {e}")
    except BrokenPipeError:
        # The reader closed early, as `| head` does. Keep Python from complaining again at exit.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())


if __name__ == "__main__":
    main()
