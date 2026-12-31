"""Postgres: one group of schemas per build, in one database."""
import json
import os
import re
import secrets
from contextlib import contextmanager

import duckdb

from .engines import NO_TEXT, Refused, Warehouse, quoted
from .util import DBT_TIMEOUT, Stop, policy, project

PASSWORD = "FACTORY_DB_PASSWORD"
QUERY_PASSWORD = "FACTORY_DB_QUERY_PASSWORD"
SECRET = "DBT_ENV_SECRET_FACTORY_DB"  # dbt hides variables with this start in its logs, and models cannot read them


class Postgres(Warehouse):
    """Raw tables are read where they are. What a build may touch is best decided by the database: use a role that can
    only read the raw schemas."""
    name, dialect, max_name = "Postgres", "postgres", 63
    build_help = ("dbt compares unit test rows on Postgres as text. Write each expected number in quotes, exactly as Postgres "
                  "prints it: '25.50' for a numeric(12, 2), and '0' for a 0 that comes from coalesce(x, 0). ")
    can_sample = True
    guarded = ("database", "grants", "pre-hook", "post-hook", "sql_header")
    # They read tables, files or other servers that are named inside a text, or change something outside the query.
    forbidden_functions = (r"(query|table|cursor|schema|database)_to_xml\w*|ts_stat|dblink\w*|lo_\w+|set_config|setval|nextval|"
                           r"pg_(read|ls|stat)_\w+|pg_sleep\w*|pg_\w*(terminate|cancel|reload|rotate|advisory|notify|logical|wal)\w*")

    def __init__(self, config):
        try:
            import psycopg2
            import sqlglot
        except ImportError:
            raise Stop("Postgres support is not installed. Run `uv add 'dbt-factory[postgres]'`.")
        config = {**config, "user": os.environ.get("FACTORY_DB_USER") or config.get("user")}
        if missing := [k for k in ("host", "database", "user", "schema_prefix") if not config.get(k)]:
            raise Stop(f"engine in factory/policy.yml needs: {', '.join(missing)}")
        if not config.get("raw_schema") and not config.get("sources"):
            raise Stop("engine in factory/policy.yml needs: raw_schema")
        if "password" in config:
            raise Stop(f"Do not write the password in factory/policy.yml, because agents can read it. Use {PASSWORD} or ~/.pgpass.")
        self.c, self.driver, self.sqlglot = config, psycopg2, sqlglot
        self.catalog = config["database"].lower()
        self.check_names()
        self.Error = (psycopg2.Error, sqlglot.errors.SqlglotError, Refused)
        self.queries = 0

    def options(self, seconds=None):
        """The server itself stops a slow query. Stopping dbt would leave it running."""
        return f"-c statement_timeout={int((seconds or policy().get('dbt_timeout_seconds', DBT_TIMEOUT)) * 1000)}"

    @contextmanager
    def cursor(self, write=False, isolation=None, seconds=None):
        """A connection per use, because an agent's session can outlast one."""
        c, user, password = self.c, self.c["user"], os.environ.get(PASSWORD)
        if seconds and c.get("query_user"):  # a person's query may use a role of its own
            user, password = c["query_user"], os.environ.get(QUERY_PASSWORD)
        con = self.driver.connect(host=c["host"], port=c.get("port", 5432), dbname=c["database"], user=user,
                                  password=password or None, sslmode=c.get("sslmode", "prefer"),
                                  connect_timeout=10, options=self.options(seconds), application_name="dbt-factory")
        try:
            con.set_session(readonly=not write, isolation_level=isolation)
            with con, con.cursor() as cur:
                yield cur
        finally:
            con.close()

    def run(self, sql, args=None, limit=None, write=False, seconds=None):
        with self.cursor(write, seconds=seconds) as cur:
            cur.execute(sql, args)
            self.queries += 1
            if not cur.description:
                return [], []
            rows = cur.fetchmany(limit) if limit else cur.fetchall()
            # Lists and JSON as text, so that rows can be counted and compared.
            return ([d[0] for d in cur.description],
                    [tuple(json.dumps(v, default=str, ensure_ascii=False) if isinstance(v, (list, dict)) else v for v in r) for r in rows])

    def schemas(self, folder):
        names = [n for n, in self.run("select nspname from pg_catalog.pg_namespace order by 1")[1]]
        return [n for n in names if self.owned(folder, n) and n not in self.sources.values()]

    def prepare(self, out, raw_dir):
        try:
            _, [(strong, creates)] = self.run(
                "select rolsuper or pg_has_role(current_user, 'pg_read_server_files', 'member') "
                "or pg_has_role(current_user, 'pg_execute_server_program', 'member') "
                "or pg_has_role(current_user, 'pg_read_all_data', 'member'), "
                "has_database_privilege(current_database(), 'create') from pg_catalog.pg_roles where rolname = current_user")
        except self.driver.OperationalError as e:
            raise Stop(f"Cannot connect to Postgres. The password comes from {PASSWORD} or ~/.pgpass.\n{e}")
        if strong:
            raise Stop(f"The role {self.c['user']} can read the whole server. Use one that can only read the raw schemas and "
                       "create its own.")
        if not creates:
            raise Stop(f"The role {self.c['user']} may not create schemas in {self.c['database']}. "
                       f"Run: grant create on database {self.c['database']} to {self.c['user']}")
        if self.sampled:
            self.check_sample()
        seen = {s for s, *_ in self.catalog_columns(list(self.sources.values()))}
        for schema in self.sources.values():
            if schema not in seen:
                raise Stop(f"There are no tables that {self.c['user']} can read in {schema}. Grant select on them, or run "
                           "`uv run factory load-raw` to copy the CSV files there.")
        if {"runs", "drafts"} & set(out.relative_to(project().state).parts):
            self.clean(out)

    def clean(self, folder):
        """Remove a build's schemas. Only ever touches names the factory made."""
        try:
            for name in self.schemas(folder):
                self.run(f"drop schema {quoted(name)} cascade", write=True)
        except self.driver.Error as e:
            raise Stop(f"Could not remove the tables of this run ({self.space(folder)}_*).\n{e}")

    def load_raw(self, raw_dir, tmp):
        """Copy the sample CSV files to the raw schema, once. DuckDB works out the column types."""
        types = {"BIGINT": "bigint", "INTEGER": "integer", "DOUBLE": "double precision", "BOOLEAN": "boolean", "DATE": "date",
                 "TIMESTAMP": "timestamp"}
        from psycopg2.extras import execute_values
        schema, files = self.physical(None, "raw"), sorted(raw_dir.glob("*.csv"))
        if not files:
            raise Stop(f"There are no CSV files in {raw_dir}.")
        existing = {t for _, t, *_ in self.catalog_columns([schema])}
        for f in files:
            if f.stem in existing:
                yield f"kept     {schema}.{f.stem} (already there)"
                continue
            with duckdb.connect() as con:
                rel = con.read_csv(str(f))
                cols = [(quoted(c), types.get(str(t), "text")) for c, t in zip(rel.columns, rel.types)]
                rows = rel.project(", ".join(f"{c}::varchar" if t == "text" else c for c, t in cols)).fetchall()
            table = f"{quoted(schema)}.{quoted(f.stem)}"
            with self.cursor(write=True) as cur:
                cur.execute(f"create schema if not exists {quoted(schema)}")
                cur.execute(f"create table {table} ({', '.join(f'{c} {t}' for c, t in cols)})")
                if rows:
                    execute_values(cur, f"insert into {table} values %s", rows)
            yield f"created  {schema}.{f.stem} ({len(rows)} rows)"

    def check_sample(self):
        """The sample must exist and look like the tables it came from."""
        real, sample = ({(name, *rest) for name, schema in names.items() for s, *rest in rows if s == schema}
                        for names in (self.real_sources, self.sample_schemas)
                        for rows in [self.catalog_columns(list(names.values()))])
        if not sample:
            raise Stop("There is no sample yet. Run `uv run factory sample`.")
        tables = {c[:2] for c in sample}
        if changed := sorted({c[:2] for c in {c for c in real if c[:2] in tables} ^ sample}):
            raise Stop(f"{'.'.join(changed[0])} has other columns now than when the sample was made. Run `uv run factory sample`.")

    def foreign_keys(self, tables):
        from .sample import Link
        names = {real: name for name, real in self.real_sources.items()}
        rows = self.run("""select cn.nspname, c.relname, ca.attname, pn.nspname, p.relname, pa.attname
                           from pg_catalog.pg_constraint as k
                           join pg_catalog.pg_class as c on c.oid = k.conrelid
                           join pg_catalog.pg_namespace as cn on cn.oid = c.relnamespace
                           join pg_catalog.pg_class as p on p.oid = k.confrelid
                           join pg_catalog.pg_namespace as pn on pn.oid = p.relnamespace
                           join pg_catalog.pg_attribute as ca on ca.attrelid = c.oid and ca.attnum = k.conkey[1]
                           join pg_catalog.pg_attribute as pa on pa.attrelid = p.oid and pa.attnum = k.confkey[1]
                           where k.contype = 'f' and cardinality(k.conkey) = 1
                             and cn.nspname = any(%s) and pn.nspname = any(%s) order by 1, 2, 3""", (list(names), list(names)))[1]
        links = [Link((names[a], b), c, (names[d], e), f) for a, b, c, d, e, f in rows]
        return [k for k in links if k.fk in tables.get(k.child, {}) and k.key in tables.get(k.parent, {})]

    def fill_sample(self, tables, steps, links, masked, size, pattern):
        """Copy the chosen rows in one transaction, from one moment in time. Rows are put together in temporary tables that
        only this connection sees, and personal data is masked on the way out of them."""
        pick = {t: f"pick_{i}" for i, t in enumerate(steps)}
        real = {t: f"{quoted(self.real_sources[t[0]])}.{quoted(t[1])}" for t in steps}
        # The same rows every time, and not the oldest ones.
        order, most, salt, counts = "order by hashtextextended(cast(t as text), 0)", size * 50, secrets.token_hex(16), {}

        def match(col_a, type_a, b, col_b, type_b, no=False):
            """Rows whose value is in b. Types may differ between tables, and then the text decides."""
            x, y = (f"t.{quoted(col_a)}", f"p.{quoted(col_b)}")
            if type_a != type_b:
                x, y = f"cast({x} as text)", f"cast({y} as text)"
            return f"{'not ' if no else ''}exists (select 1 from {b} as p where {y} = {x})"

        with self.cursor(write=True, isolation="REPEATABLE READ") as cur:
            def count(name):
                cur.execute(f"select count(*) from {name}")
                return cur.fetchone()[0]

            cut = set()
            for t, link in steps.items():
                limit, where = size, "true"
                if link:
                    limit = most
                    where = match(link.fk, tables[t][link.fk], pick[link.parent], link.key, tables[link.parent][link.key])
                cur.execute(f"create temp table {pick[t]} on commit drop as select t.* from {real[t]} as t where {where} {order} limit {limit + 1}")
                if count(pick[t]) > limit:
                    if link:
                        cut.add(t)
                    elif any(k.parent == t and k.child != t and k.child in counts for k in links):
                        # Its rows are chosen by the tables that refer to it.
                        cur.execute(f"truncate {pick[t]}")
                    if count(pick[t]):
                        cur.execute(f"delete from {pick[t]} where ctid in (select ctid from {pick[t]} order by ctid desc limit 1)")
                counts[t] = 0
            for _ in range(20):  # a table can refer to itself, and a chain has an end
                added = 0
                for k in links:
                    child, parent = tables[k.child][k.fk], tables[k.parent][k.key]
                    cur.execute(f"insert into {pick[k.parent]} select t.* from {real[k.parent]} as t where "
                                + match(k.key, parent, pick[k.child], k.fk, child) + " and "
                                + match(k.key, parent, pick[k.parent], k.key, parent, no=True))
                    added += cur.rowcount
                if not added:
                    break
            for schema in self.sample_schemas.values():
                cur.execute(f"drop schema if exists {quoted(schema)} cascade")
                cur.execute(f"create schema {quoted(schema)}")
            for t in steps:
                cols = ", ".join(f"{self.mask(c, dtype, c in masked[t], salt, pattern)} as {quoted(c)}" for c, dtype in tables[t].items())
                cur.execute(f"create table {quoted(self.sample_schemas[t[0]])}.{quoted(t[1])} as select {cols} from {pick[t]}")
                counts[t] = count(pick[t]), t in cut
            self.queries += 1
        return counts

    def mask(self, col, dtype, always, salt, pattern):
        """The same value always gets the same mask, so joins still work. The salt is thrown away, so nobody can guess values
        and compare. An email stays an email, so that the check for personal data still finds it in the models."""
        c, text = quoted(col), f"cast({quoted(col)} as text)"
        pattern = pattern.replace("'", "''")
        digest = f"md5('{salt}' || {text})"
        email, other = f"'user_' || left({digest}, 12) || '@example.com'", f"'masked_' || left({digest}, 12)"
        number = f"cast(cast('x' || left({digest}, 13) as bit(52)) as bigint)"
        base = re.sub(r"[ (].*", "", dtype)
        if NO_TEXT.fullmatch(dtype):
            if not always:
                return c
            new = {"integer": f"{number} % 2147483647", "bigint": number,
                   "date": f"date '1950-01-01' + cast({number} % 20000 as int)",
                   "timestamp": f"date '1950-01-01' + cast({number} % 20000 as int)"}.get(base, "null")
            if dtype == "numeric":
                new = number
            return f"case when {c} is not null then cast({new} as {dtype}) end"
        if base in ("text", "character", "citext"):
            return f"cast(case when {text} ~* '{pattern}' then {email} when {str(always).lower()} then {other} else {text} end as {dtype})"
        found = f"to_{base}({email})" if base in ("json", "jsonb") else "null"
        return (f"case when {c} is null then null when {str(always).lower()} or {text} ~* '{pattern}' "
                f"then cast({found} as {dtype}) else {c} end")

    def compare(self, a, b):
        """How two tables differ, worked out by the server. Each is a build, a schema and a name."""
        def read(out, schema, name):
            found = [(c, d) for s, t, c, d in self.columns(out) if (s, t) == (schema, name)]
            return f"{quoted(self.physical(out, schema))}.{quoted(name)}", dict(found)
        (ta, ca), (tb, cb) = read(*a), read(*b)

        def pick(table, cols):
            # Some types, such as json, have no equality.
            both = [quoted(c) if NO_TEXT.fullmatch(cols[c]) and NO_TEXT.fullmatch(other[c]) else f"cast({quoted(c)} as text)"
                    for other in [cb if cols is ca else ca] for c in ca if c in cb]
            return f"select {', '.join(both) or '1'} from {table}"
        x, y = pick(ta, ca), pick(tb, cb)
        before, after, gone, new = self.run(
            f"select (select count(*) from {ta}), (select count(*) from {tb}), "
            f"(select count(*) from ({x} except all {y}) as d), (select count(*) from ({y} except all {x}) as d)")[1][0]
        return {"rows_before": before, "rows_after": after, "rows_changed": max(gone, new),
                "columns_added": [c for c in cb if c not in ca], "columns_removed": [c for c in ca if c not in cb]}

    def profile(self, out):
        return {"type": "postgres", "host": self.c["host"], "port": self.c.get("port", 5432), "user": self.c["user"],
                "dbname": self.c["database"], "schema": self.space(out), "threads": self.c.get("threads", 4),
                "sslmode": self.c.get("sslmode", "prefer"), "connect_timeout": 10,
                # dbt wants a password. An empty one makes Postgres look in ~/.pgpass.
                "password": f"{{{{ env_var('{SECRET}') }}}}" if os.environ.get(PASSWORD) else ""}

    def env(self):
        secret = {SECRET: os.environ[PASSWORD]} if os.environ.get(PASSWORD) else {}
        return {"PGOPTIONS": self.options(), **secret}

    def reads(self, sql):
        tree, found = super().reads(sql)
        exp = self.sqlglot.exp
        for d in tree.find_all(exp.Dot):
            if isinstance(d.expression, exp.Func) and d.this.name.lower() != "pg_catalog":
                raise Refused(f"The function {d.sql()[:80]} belongs to a schema, and may read tables this check cannot see")
        return tree, found

    def query(self, out, sql, limit=None):
        return self.run(self.translate(out, sql), limit=limit)

    def look(self, out, sql, rows, seconds):
        return self.run(self.bounded(out, sql, rows), limit=rows, seconds=seconds)

    def estimate(self, out, sql):
        """The size of the tables that the plan reads. An index can make the query read less."""
        plan = self.run(f"explain (format json, verbose) {self.translate(out, sql)}", seconds=30)[1][0][0]
        todo, names = [p["Plan"] for p in json.loads(plan)], set()
        while todo:
            p = todo.pop()
            todo += p.get("Plans", [])
            if "Relation Name" in p:
                names.add((p["Schema"], p["Relation Name"]))
        sizes = [self.run("""select greatest(c.reltuples, 0), pg_table_size(c.oid) from pg_catalog.pg_class as c
                             join pg_catalog.pg_namespace as n on n.oid = c.relnamespace where n.nspname = %s and c.relname = %s""", n)[1][0]
                 for n in names]
        return {"tables": sorted(f"{self.logical(out, s)}.{t}" for s, t in names),
                "rows": int(sum(r for r, _ in sizes)), "mb": round(sum(b for _, b in sizes) / 1e6, 1)}

    def catalog_columns(self, schemas):
        """Every column the role may read, also of materialized views, which information_schema leaves out."""
        return self.run("""select n.nspname, c.relname, a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod)
                           from pg_catalog.pg_class as c
                           join pg_catalog.pg_namespace as n on n.oid = c.relnamespace
                           join pg_catalog.pg_attribute as a on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped
                           where c.relkind in ('r', 'v', 'm', 'f', 'p') and n.nspname = any(%s)
                             and has_schema_privilege(n.oid, 'usage') and has_column_privilege(c.oid, a.attnum, 'select')
                           order by 1, 2, a.attnum""", (schemas,))[1]

    def columns(self, out):
        return [(self.logical(out, s), *rest) for s, *rest in self.catalog_columns([*self.sources.values(), *self.schemas(out)])]

    def as_text(self, col, dtype):
        return f"cast({col} as text)"

    def matches(self, text, pattern):
        return f"{text} ~* '{pattern}'"

    def absent(self, error):
        return getattr(error, "pgcode", None) in ("42P01", "3F000")

    def raw_state(self, out):
        """A checksum per raw table this role could change. A table it can only read needs none."""
        found = {}
        for name, real in self.sources.items():
            tables = self.run("""select c.relname from pg_catalog.pg_class as c join pg_catalog.pg_namespace as n on n.oid = c.relnamespace
                                 where n.nspname = %s and c.relkind in ('r', 'p')
                                   and has_table_privilege(c.oid, 'insert, update, delete, truncate')""", (real,))[1]
            for t, in tables:
                found[f"{name}.{t}"] = self.run("select count(*), sum(hashtextextended(cast(t as text), 0)) "
                                                f"from {quoted(real)}.{quoted(t)} as t")[1]
        return found

    def usage(self):
        return {"queries": self.queries}
