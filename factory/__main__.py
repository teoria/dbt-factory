import argparse
import sys

from . import pipeline
from .util import Stop


def main():
    p = argparse.ArgumentParser(prog="factory.sh", description="Turn data tickets into checked dbt changes.")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="work on a ticket")
    r.add_argument("ticket")
    r.add_argument("--agent", choices=["claude", "replay"], default="claude")
    r.add_argument("--record", action="store_true", help="save the sessions so they can be replayed")
    r.add_argument("--no-ship", action="store_true", help="stop before shipping a low-risk change")
    a = sub.add_parser("approve", help="approve a waiting change and ship it")
    a.add_argument("ticket")
    a.add_argument("--by", required=True)
    s = sub.add_parser("ship", help="ship a change that is ready")
    s.add_argument("ticket")
    w = sub.add_parser("watch", help="test new raw data and open draft tickets for failures")
    w.add_argument("--raw", default="raw_data")
    sub.add_parser("status", help="list runs")
    o = p.parse_args()
    try:
        if o.cmd == "run":
            pipeline.run(o.ticket, o.agent, o.record, not o.no_ship)
        elif o.cmd == "approve":
            pipeline.approve(o.ticket, o.by)
        elif o.cmd == "ship":
            pipeline.ship(o.ticket)
        elif o.cmd == "watch":
            pipeline.watch(o.raw)
        else:
            pipeline.status()
    except Stop as e:
        sys.exit(f"Stopped: {e}")


main()
