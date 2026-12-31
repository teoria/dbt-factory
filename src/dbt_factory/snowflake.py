"""Snowflake: one group of schemas per build, in one database."""
import atexit
import json
import os
import re
import warnings
from pathlib import Path

import duckdb

from .engines import Refused, Warehouse, literal
from .util import DBT_TIMEOUT, Stop, policy, project

PASSWORD, PASSPHRASE = "FACTORY_DB_PASSWORD", "FACTORY_DB_KEY_PASSPHRASE"
SECRETS = {PASSWORD: "DBT_ENV_SECRET_FACTORY_DB", PASSPHRASE: "DBT_ENV_SECRET_FACTORY_KEY"}  # dbt hides these in its logs
STRONG = {"ACCOUNTADMIN", "SECURITYADMIN", "SYSADMIN", "USERADMIN", "ORGADMIN", "GLOBALORGADMIN"}


class Snowflake(Warehouse):
    """Raw tables are read where they are. Snowflake has no read-only session, so what a build may touch is best decided by
    its role.

    Snowflake stores names in capitals unless they are quoted. Here they are lowercase, as people and dbt write them.
    A name that really has small letters keeps its quotes, so it cannot be taken for another one.
    """
    name = "Snowflake"
    dialect = "snowflake"
    guarded = ("database", "grants", "pre-hook", "post-hook", "sql_header", "copy_grants", "external_volume", "base_location", "catalog",
               "catalog_name", "row_access_policy", "table_tag", "snowflake_warehouse", "secure")
    forbidden_functions = (r"system\$.*|get_ddl|get_\w*url|ai_\w+|result_scan|last_query_id|\w*external\w*|infer_schema|"
                           r"query_history\w*|login_history\w*|to_file|try_to_file")

    def __init__(self, config):
        try:
            import snowflake.connector
            import sqlglot
        except ImportError:
            raise Stop("Snowflake support is not installed. Run `uv add 'dbt-factory[snowflake]'`.")
        config = {**config, "user": os.environ.get("FACTORY_DB_USER") or config.get("user")}
        if missing := [k for k in ("account", "user", "role", "warehouse", "database", "schema_prefix") if not config.get(k)]:
            raise Stop(f"engine in factory/policy.yml needs: {', '.join(missing)}")
        if not config.get("raw_schema") and not config.get("sources"):
            raise Stop("engine in factory/policy.yml needs: raw_schema")
        if "password" in config:
            raise Stop(f"Do not write the password in factory/policy.yml, because agents can read it. Use {PASSWORD}.")
        for k in ("role", "warehouse", "database"):
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]*", str(config[k])):
                raise Stop(f"engine.{k} may only hold letters, digits, underscores and dollar signs.")
        if key := config.get("private_key_path"):
            config["private_key_path"] = str(path := Path(key).expanduser().resolve())
            if path.is_relative_to(project().root.resolve()):
                raise Stop("Keep the private key outside the project, because agents can read every file in it.")
        self.c, self.connector, self.sqlglot = config, snowflake.connector, sqlglot
        self.catalog = config["database"].lower()
        self.check_names()
        self.Error = (snowflake.connector.Error, sqlglot.errors.SqlglotError, Refused)
        self.open, self.queries = {}, 0

    def connection(self, seconds):
        """One for each time limit, because the limit belongs to the session. Signing in is slow, so they are kept."""
        if seconds not in self.open:
            c, extra = self.c, {}
            if os.environ.get(PASSWORD):
                extra["password"] = os.environ[PASSWORD]
            if c.get("private_key_path"):
                extra["private_key_file"] = c["private_key_path"]
                if os.environ.get(PASSPHRASE):
                    extra["private_key_file_pwd"] = os.environ[PASSPHRASE]
            extra |= {k: c[k] for k in ("authenticator", "host", "port", "protocol") if c.get(k)}
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", FutureWarning)  # about later versions of the connector
                con = self.connector.connect(
                    account=c["account"], user=c["user"], role=c["role"], warehouse=c["warehouse"], database=c["database"],
                    application="dbt_factory", client_session_keep_alive=True, login_timeout=60,
                    session_parameters={"STATEMENT_TIMEOUT_IN_SECONDS": int(seconds), "QUERY_TAG": "dbt-factory"}, **extra)
            atexit.register(con.close)
            self.open[seconds] = con
        return self.open[seconds]

    def run(self, sql, args=None, limit=None, seconds=None):
        with self.connection(seconds or policy().get("dbt_timeout_seconds", DBT_TIMEOUT)).cursor() as cur:
            cur.execute(sql, args)
            self.queries += 1
            rows = cur.fetchmany(limit) if limit else cur.fetchall()
            return [self.shown(d[0]) for d in cur.description], rows

    @staticmethod
    def shown(name):
        return name.lower() if re.fullmatch(r"[A-Z_][A-Z0-9_$]*", name) else f'"{name}"'

    def quote(self, name):
        if name.startswith('"'):
            return name
        return '"' + (name.upper() if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]*", name) else name).replace('"', '""') + '"'

    def fold(self, identifier):
        return self.shown(identifier.name) if identifier.args.get("quoted") else identifier.name.lower()

    def stored(self, schema):
        return schema.upper()

    def roles(self):
        """The role in use, and whether the user's other roles count too."""
        role, others = self.run("select current_role(), current_secondary_roles()")[1][0]
        found = json.loads(others or "{}")
        # `ALL` counts even when there is no other role yet, because the user may get one later.
        return role, found.get("roles") or ("ALL" if str(found.get("value")).upper() == "ALL" else "")

    def prepare(self, out, raw_dir):
        try:
            role, others = self.roles()
        except self.connector.Error as e:
            raise Stop(f"Cannot connect to Snowflake. The password or access token comes from {PASSWORD}, or set private_key_path.\n{e}")
        if role is None or role.upper() in STRONG:
            raise Stop(f"The role {role} can do too much. Use one that can only read the raw schemas and create its own.")
        if others:
            raise Stop(f"The user {self.c['user']} works with all its roles at once, so the role is no limit. Run: "
                       f"alter user {self.c['user']} set default_secondary_roles = ()")
        seen = {s for s, *_ in self.catalog_columns(list(self.sources.values()))}
        for schema in self.sources.values():
            if schema not in seen:
                raise Stop(f"There are no tables that {role} can read in {schema}. Grant select on them, or run "
                           "`uv run factory load-raw` to copy the CSV files there.")
        if {"runs", "drafts"} & set(out.relative_to(project().state).parts):
            self.clean(out)

    def schemas(self, folder):
        names = [self.shown(n) for n, in self.run("select schema_name from information_schema.schemata order by 1")[1]]
        return [n for n in names if self.owned(folder, n) and n not in self.sources.values()]

    def clean(self, folder):
        """Remove a build's schemas. Only ever touches names the factory made."""
        try:
            for name in self.schemas(folder):
                self.run(f"drop schema if exists {self.quote(name)} cascade")
        except self.connector.Error as e:
            raise Stop(f"Could not remove the tables of this run ({self.space(folder)}_*).\n{e}")

    def load_raw(self, raw_dir, tmp):
        """Copy the sample CSV files to the raw schema, once. DuckDB works out the column types."""
        types = {"BIGINT": "number(38, 0)", "INTEGER": "number(38, 0)", "DOUBLE": "float", "BOOLEAN": "boolean", "DATE": "date",
                 "TIMESTAMP": "timestamp_ntz"}
        schema, files = self.physical(None, "raw"), sorted(raw_dir.glob("*.csv"))
        if not files:
            raise Stop(f"There are no CSV files in {raw_dir}.")
        self.run(f"create schema if not exists {self.quote(schema)}")
        existing = {t for _, t, *_ in self.catalog_columns([schema])}
        for f in files:
            if f.stem.lower() in existing:
                yield f"kept     {schema}.{f.stem} (already there)"
                continue
            with duckdb.connect() as con:
                rel = con.read_csv(str(f))
                cols = [(self.quote(c), types.get(str(t), "varchar")) for c, t in zip(rel.columns, rel.types)]
                rows = rel.project(", ".join(f'"{c}"::varchar' for c in rel.columns)).fetchall()
            table = f"{self.quote(schema)}.{self.quote(f.stem)}"
            self.run(f"create table {table} ({', '.join(f'{c} {t}' for c, t in cols)})")
            if rows:
                with self.connection(policy().get("dbt_timeout_seconds", DBT_TIMEOUT)).cursor() as cur:
                    cur.executemany(f"insert into {table} values ({', '.join(['%s'] * len(cols))})", rows)
            yield f"created  {schema}.{f.stem} ({len(rows)} rows)"

    def profile(self, out):
        c = self.c
        p = {"type": "snowflake", "schema": self.space(out), "threads": c.get("threads", 4), "query_tag": "dbt-factory",
             **{k: c[k] for k in ("account", "user", "role", "warehouse", "database", "private_key_path", "authenticator", "host", "port",
                                  "protocol") if c.get(k)}}
        for name, key in ((PASSWORD, "password"), (PASSPHRASE, "private_key_passphrase")):
            if os.environ.get(name):
                p[key] = f"{{{{ env_var('{SECRETS[name]}') }}}}"
        return p

    def env(self):
        return {secret: os.environ[name] for name, secret in SECRETS.items() if os.environ.get(name)}

    def query(self, out, sql, limit=None):
        return self.run(self.translate(out, sql), limit=limit)

    def look(self, out, sql, rows, seconds):
        return self.run(self.bounded(out, sql, rows), limit=rows, seconds=seconds)

    def estimate(self, out, sql):
        """What the plan would read. Snowflake bills the time its warehouse is awake, not the bytes."""
        plan = json.loads(self.run(f"explain using json {self.translate(out, sql)}", seconds=30)[1][0][0])
        tables = sorted({".".join([self.logical(out, self.shown(s)), self.shown(t)]) for step in plan.get("Operations", []) for op in step
                         for name in op.get("objects", []) if len(parts := name.split(".")) == 3 for _, s, t in [parts]})
        return {"tables": tables, "mb": round(plan.get("GlobalStats", {}).get("bytesAssigned", 0) / 1e6, 1)}

    def catalog_columns(self, schemas):
        names = ", ".join(literal(self.stored(s)) for s in schemas)
        found = self.run("select table_schema, table_name, column_name, data_type from information_schema.columns "
                         f"where table_schema in ({names}) order by table_schema, table_name, ordinal_position")[1]
        return [(self.shown(s), self.shown(t), self.shown(c), d) for s, t, c, d in found]

    def columns(self, out):
        return [(self.logical(out, s), *rest) for s, *rest in self.catalog_columns([*self.sources.values(), *self.schemas(out)])]

    def as_text(self, col, dtype):
        if dtype.upper() in ("VARIANT", "OBJECT", "ARRAY", "MAP", "VECTOR", "GEOGRAPHY", "GEOMETRY"):
            return f"to_json({'' if dtype.upper() == 'VARIANT' else 'to_variant('}{col}{'' if dtype.upper() == 'VARIANT' else ')'})"
        return f"cast({col} as varchar)"

    def matches(self, text, pattern):
        # Not regexp_like, which only matches the whole text.
        return f"regexp_instr({text}, {literal(pattern.replace(chr(92), chr(92) * 2))}, 1, 1, 0, 'i') > 0"

    def absent(self, error):
        return getattr(error, "errno", None) in (2003, 2043)

    def writable(self, schemas):
        """Raw tables that the role was given the right to change. Rights that come through another role are not listed."""
        names = ", ".join(literal(self.stored(s)) for s in schemas)
        return {(self.shown(s), self.shown(t)) for s, t in self.run(
            f"select table_schema, table_name from information_schema.table_privileges where table_schema in ({names}) "
            "and grantee = current_role() and privilege_type in ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'OWNERSHIP')")[1]}

    def raw_state(self, out):
        """When each raw table that this role could change was last changed."""
        real = {schema: name for name, schema in self.sources.items()}
        if not (mine := self.writable(list(real))):
            return {}
        names = ", ".join(literal(self.stored(s)) for s in real)
        found = [(self.shown(s), self.shown(t), rest) for s, t, *rest in self.run(
            f"select table_schema, table_name, row_count, bytes, last_altered from information_schema.tables where table_schema in ({names})")[1]]
        return {f"{real[s]}.{t}": rest for s, t, rest in found if (s, t) in mine}

    def usage(self):
        return {"queries": self.queries}
