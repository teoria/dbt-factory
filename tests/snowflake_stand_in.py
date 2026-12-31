"""Runs fakesnow (0.15.1) as a server, and answers like Snowflake where it does not.

- It does not know secondary roles. The user has none.
- It cannot explain a query. The answer here has the same shape as Snowflake's, with the tables that the query names.
- It does not know rights. The role may change every raw table.
"""
import gzip
import json
import re
import threading
import time

import sqlglot
import uvicorn
from fakesnow.server import create_app


def correct(sql):
    if "current_secondary_roles()" in sql:
        return """select 'FACTORY', '{"roles":"","value":""}'"""
    if m := re.match(r"explain using json (.*)", sql, re.S):
        tables = [f"SHOP.{t.db}.{t.name}".upper() for t in sqlglot.parse_one(m[1], read="snowflake").find_all(sqlglot.exp.Table)]
        plan = {"GlobalStats": {"partitionsTotal": 1, "partitionsAssigned": 1, "bytesAssigned": 2_500_000},
                "Operations": [[{"id": 0, "operation": "Result"}, *({"id": i, "operation": "TableScan", "objects": [t]}
                                                                    for i, t in enumerate(tables, 1))]]}
        return f"select '{json.dumps(plan)}'"
    if "information_schema.table_privileges" in sql:
        return re.sub(r"table_privileges(.*?) and grantee.*", r"tables\1", sql, flags=re.S)
    return sql


def corrected(app):
    async def run(scope, receive, send):
        if scope["type"] != "http" or "query-request" not in scope["path"]:
            return await app(scope, receive, send)
        body, more = b"", True
        while more:
            part = await receive()
            body, more = body + part.get("body", b""), part.get("more_body", False)
        zipped = body[:2] == b"\x1f\x8b"
        asked = json.loads(gzip.decompress(body) if zipped else body)
        asked["sqlText"] = correct(asked["sqlText"])
        body = json.dumps(asked).encode()
        body = gzip.compress(body) if zipped else body
        headers = [(k, v) for k, v in scope["headers"] if k != b"content-length"] + [(b"content-length", str(len(body)).encode())]
        sent = False

        async def again():
            nonlocal sent
            if sent:
                return await receive()
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}

        await app({**scope, "headers": headers}, again, send)
    return run


def start():
    """The running server, and its port."""
    server = uvicorn.Server(uvicorn.Config(corrected(create_app()), host="127.0.0.1", port=0, log_level="error"))
    threading.Thread(target=server.run, daemon=True).start()
    for _ in range(300):
        if server.started:
            return server, server.servers[0].sockets[0].getsockname()[1]
        time.sleep(0.1)
    raise AssertionError("fakesnow does not start")
