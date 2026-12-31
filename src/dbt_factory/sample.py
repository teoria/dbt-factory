"""A small, consistent part of the raw tables: which rows go together.

It starts at one main table, takes some of its rows and everything that belongs to them, then adds what those rows refer to.
So joins hold, and totals per row of the main table are the real ones.
"""
import re
from collections import namedtuple

from .engines import engine
from .util import Stop, dbt, manifest, policy, project

SETTINGS = {"rows": 1000, "main": [], "links": [], "mask": []}
Link = namedtuple("Link", "child fk parent key")  # tables are (source name, table)


def settings():
    given = engine().c.get("sample") or {}
    if not isinstance(given, dict) or set(given) - set(SETTINGS):
        raise Stop(f"engine.sample in factory/policy.yml may hold: {', '.join(SETTINGS)}")
    s = SETTINGS | {k: v for k, v in given.items() if v is not None}
    if type(s["rows"]) is not int or s["rows"] < 1:
        raise Stop("engine.sample.rows must be a whole number above 0.")
    if not all(isinstance(s[k], list) and all(isinstance(v, str) for v in s[k]) for k in ("main", "links", "mask")):
        raise Stop("engine.sample: main, links and mask are lists of names such as raw.orders or raw.orders.id.")
    return s


def column(text, tables):
    """`raw.orders.id` as a table and a column that exist."""
    schema, table, col = (text.strip().split(".") + ["", ""])[:3]
    if col not in tables.get((schema, table), {}):
        raise Stop(f"engine.sample in factory/policy.yml names {text.strip()}, which is not a raw column. Write source.table.column.")
    return (schema, table), col


def given_links(texts, tables):
    for text in texts:
        if text.count("=") != 1:
            raise Stop(f"engine.sample.links: write `raw.payments.order_id = raw.orders.id`, not `{text}`.")
        (child, fk), (parent, key) = (column(t, tables) for t in text.split("="))
        yield Link(child, fk, parent, key)


class Tracer:
    """Follows a model's column back to the raw column it is a plain copy of."""

    def __init__(self, m, tables):
        self.m, self.tables, self.db = m, tables, engine()
        self.nodes = {(n["schema"], n["alias"]): key for key, n in m["nodes"].items() if n["resource_type"] == "model"}
        self.raw = {(real, t): (name, t) for name, real in self.db.real_sources.items() for s, t in tables if s == name}
        self.schema = {}
        for (name, t), cols in tables.items():
            self.schema.setdefault(self.db.real_sources[name], {})[t] = cols

    def trace(self, key, col):
        if s := self.m["sources"].get(key):
            found = self.raw.get((s["schema"], s["identifier"]))
            return (found, col) if found and col in self.tables[found] else None
        n = self.m["nodes"].get(key, {})
        if n.get("resource_type") != "model" or not n.get("compiled_code"):
            return None
        from sqlglot import exp
        from sqlglot.errors import SqlglotError
        from sqlglot.lineage import lineage
        try:
            node = lineage(col, n["compiled_code"], schema=self.schema, dialect=self.db.dialect)
        except (SqlglotError, ValueError, KeyError):
            return None
        while not isinstance(node.expression, exp.Table):
            e = node.expression
            while isinstance(e, (exp.Alias, exp.Cast)):
                e = e.this
            if len(node.downstream) != 1 or not isinstance(e, exp.Column):
                return None
            node = node.downstream[0]
        table, name = (node.expression.db, node.expression.name), node.name.split(".")[-1].strip('"')
        if table in self.raw:
            return (self.raw[table], name) if name in self.tables[self.raw[table]] else None
        return self.trace(self.nodes[table], name) if table in self.nodes else None


def links_in_tests(m, tables):
    """The project's `relationships` tests say which tables belong together."""
    tracer, links, lost = Tracer(m, tables), [], []
    for n in m["nodes"].values():
        meta = n.get("test_metadata") or {}
        if meta.get("name") != "relationships":
            continue
        kw, ends = meta["kwargs"], n["depends_on"]["nodes"]
        names = re.findall(r"['\"]([^'\"]+)['\"]", str(kw.get("to")))
        parent = next((k for k in ends if names and k.split(".")[-1] == names[-1]), None)
        child = next((k for k in ends if k != parent), parent)
        a = child and tracer.trace(child, kw.get("column_name") or "")
        b = parent and tracer.trace(parent, kw.get("field") or "")
        if a and b:
            links.append(Link(*a, *b))
        else:
            lost.append(n["name"])
    return links, lost


def plan(tables, links, main):
    """The order to fill tables in: (table, None) starts from its own rows, (table, link) takes all that belong to the parent's."""
    def below(start):
        found, queue = {start: None}, [start]
        for t in queue:
            for link in links:
                if link.parent == t and link.child not in found:
                    found[link.child] = link
                    queue.append(link.child)
        return found

    steps = {}
    while left := [t for t in sorted(tables) if t not in steps]:
        first = next((t for t in main if t in left), None) or max(left, key=lambda t: len(below(t).keys() & set(left)))
        for t, link in below(first).items():
            if t not in steps and (link is None or link.parent in steps):
                steps[t] = link
    return steps


def make(out, say):
    """Fill the sample schemas. Returns nothing: the engine has the tables."""
    db = engine()
    s = settings()
    ok, log = dbt("compile", project().root, out)
    if not ok:
        raise Stop(f"The project does not compile.\n{log[-1500:]}")
    m, tables = manifest(out), {}
    used = {(n["schema"].lower(), n["identifier"]) for n in m["sources"].values()}
    for name, real in db.real_sources.items():
        for schema, table, col, dtype in db.catalog_columns([real]):
            if (schema, table) in used:
                tables.setdefault((name, table), {})[col] = dtype
    if not tables:
        raise Stop("None of the project's dbt sources point at the schemas under engine.sources in factory/policy.yml.")
    main = []
    for t in s["main"]:
        main.append(tuple(t.split(".")))
        if main[-1] not in tables:
            raise Stop(f"engine.sample.main names {t}, which is not a source of this project.")
    found, lost = links_in_tests(m, tables)
    links = list(dict.fromkeys([*given_links(s["links"], tables), *db.foreign_keys(tables), *found]))
    for link in links:
        say(f"  {'.'.join(link.child)}.{link.fk} belongs to {'.'.join(link.parent)}.{link.key}")
    for name in lost:
        say(f"  could not follow the test {name} back to raw columns")
    rule = policy()["personal_data"]
    steps = plan(tables, links, main)
    masked = {}
    for t in s["mask"]:
        table, col = column(t, tables)
        masked.setdefault(table, set()).add(col)
    for t, cols in tables.items():
        keys = {c for c in cols if re.search(rule["column_names"], c, re.I)}
        # address_id is a key, not an address.
        keys = {c for c in keys if not (c.lower().endswith("_id") and re.match(r"(big|small)?int|uuid", cols[c]))}
        masked.setdefault(t, set()).update(keys)
    counts = db.fill_sample(tables, steps, links, masked, s["rows"], rule["value_pattern"])
    linked = {t for link in links for t in (link.child, link.parent)}
    for t, (rows, cut) in counts.items():
        notes = [f"masked: {', '.join(sorted(masked[t]))}"] if masked[t] else []
        if cut:
            notes.append("more rows belonged here, so totals are too low")
        if len(tables) > 1 and t not in linked:
            notes.append("no known link to other tables, so its rows may not join")
        say(f"  {'.'.join(t)}: {rows} rows" + (f" ({'; '.join(notes)})" if notes else ""))
