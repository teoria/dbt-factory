"""Postgres: one group of schemas per build, in one database."""
import os
from contextlib import contextmanager

import duckdb

from .engines import Refused, Warehouse, quoted
from .util import DBT_TIMEOUT, Stop, policy, project

PASSWORD = "FACTORY_DB_PASSWORD"
SECRET = "DBT_ENV_SECRET_FACTORY_DB"  # dbt hides variables with this start in its logs, and models cannot read them


class Postgres(Warehouse):
    """Raw tables are read where they are. What a build may touch is best decided by the database: use a role that can
    only read the raw schemas."""
    name, dialect, max_name = "Postgres", "postgres", 63
    build_help = ("dbt compares unit test rows on Postgres as text. Write each expected number in quotes, exactly as Postgres "
                  "prints it: '25.50' for a numeric(12, 2), and '0' for a 0 that comes from coalesce(x, 0). ")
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

    def options(self):
        """The server itself stops a slow query. Stopping dbt would leave it running."""
        return f"-c statement_timeout={int(policy().get('dbt_timeout_seconds', DBT_TIMEOUT) * 1000)}"

    @contextmanager
    def cursor(self, write=False):
        """A connection per use, because an agent's session can outlast one."""
        c = self.c
        con = self.driver.connect(host=c["host"], port=c.get("port", 5432), dbname=c["database"], user=c["user"],
                                  password=os.environ.get(PASSWORD) or None, sslmode=c.get("sslmode", "prefer"),
                                  connect_timeout=10, options=self.options(), application_name="dbt-factory")
        try:
            con.set_session(readonly=not write)
            with con, con.cursor() as cur:
                yield cur
        finally:
            con.close()

    def run(self, sql, args=None, limit=None, write=False):
        with self.cursor(write) as cur:
            cur.execute(sql, args)
            self.queries += 1
            if not cur.description:
                return [], []
            rows = cur.fetchmany(limit) if limit else cur.fetchall()
            # Lists and JSON as text, so that rows can be counted and compared.
            return ([d[0] for d in cur.description],
                    [tuple(str(v) if isinstance(v, (list, dict)) else v for v in r) for r in rows])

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
