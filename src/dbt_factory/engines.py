"""Where the SQL runs. Tickets and checks say `raw.x` and `main_marts.y`; the engine finds the real tables.

Each build has its own folder (`out`) and, through the engine, its own set of tables, so two builds can be compared.
"""
import hashlib
import os
import re
import threading
from contextlib import contextmanager
from functools import cache
from pathlib import Path

import duckdb

from .util import Stop, policy, project

LOGICAL = "main"  # what dbt's target schema is called in tickets, whatever it is called in the warehouse

# Column types that cannot hold an email. Every other type is searched, so one with a new name is never skipped.
NO_TEXT = re.compile(r"(u?(tiny|small|medium|big|huge)?int(eger)?\d*|decimal|numeric|number|bignumeric|double|float\d*|real|bool(ean)?|date"
                     r"|datetime|time|timestamp\w*|interval|uuid|bytea|blob|binary)([ (][^\[<{]*)?", re.I)


@cache
def engine():
    config = policy().get("engine") or {"type": "duckdb"}
    match config.get("type"):
        case "duckdb":
            return DuckDB()
        case "athena":
            return Athena(config)
        case "postgres":
            from .postgres import Postgres
            return Postgres(config)
        case "bigquery":
            from .bigquery import BigQuery
            return BigQuery(config)
        case "snowflake":
            from .snowflake import Snowflake
            return Snowflake(config)
    raise Stop(f"Unknown engine in factory/policy.yml: {config.get('type')}")


@contextmanager
def using_sample(on):
    """Inside this block, builds and queries see the sample instead of all raw data, if the project has one."""
    db = engine()
    before, db.sampled = db.sampled, on and db.has_sample
    try:
        yield
    finally:
        db.sampled = before


class DuckDB:
    """One file per build, with the raw CSV files loaded into it."""
    name, sql_help, build_help, Error = "DuckDB", "", "", duckdb.Error
    guards = False  # the file is the sandbox
    has_sample = sampled = False
    sources = {"raw": "raw"}

    def db(self, out):
        return out / "warehouse.duckdb"

    def prepare(self, out, raw_dir):
        """Create a fresh warehouse file holding only the raw tables."""
        files = sorted(raw_dir.glob("*.csv"))
        if not files:
            raise Stop(f"There are no CSV files in {raw_dir}. Check raw_data in factory/policy.yml, or in the ticket.")
        out.mkdir(parents=True, exist_ok=True)
        self.db(out).unlink(missing_ok=True)
        with duckdb.connect(str(self.db(out))) as con:
            con.execute("create schema raw")
            for f in files:
                con.execute(f'create table raw."{f.stem}" as from read_csv(?)', [str(f)])

    def profile(self, out):
        """DuckDB itself may not touch files or the network."""
        return {"type": "duckdb", "path": str(self.db(out)), "schema": LOGICAL, "threads": 1,
                "config_options": {"enable_external_access": False}}

    def query(self, out, sql, limit=None):
        with duckdb.connect(str(self.db(out)), read_only=True, config={"enable_external_access": False}) as con:
            cur = con.execute(sql)
            rows = cur.fetchmany(limit) if limit else cur.fetchall()
            return [d[0] for d in cur.description], rows

    def look(self, out, sql, rows, seconds):
        """A person's query, stopped after some time."""
        with duckdb.connect(str(self.db(out)), read_only=True, config={"enable_external_access": False}) as con:
            clock = threading.Timer(seconds, con.interrupt)
            clock.start()
            try:
                cur = con.execute(sql)
                return [d[0] for d in cur.description], cur.fetchmany(rows)
            except duckdb.InterruptException:
                raise duckdb.Error(f"The query took longer than {seconds} seconds and was stopped.")
            finally:
                clock.cancel()

    def estimate(self, out, sql):
        """DuckDB reads a local file, so only whether the SQL is right matters."""
        self.query(out, f"explain {sql}")
        return {}

    def columns(self, out):
        return self.query(out, """select table_schema, table_name, column_name, data_type
                                  from information_schema.columns order by table_schema, table_name, ordinal_position""")[1]

    def quote(self, name):
        return quoted(name)

    def as_text(self, col, dtype):
        return f"cast({col} as varchar)"

    def matches(self, text, pattern):
        return f"regexp_matches({text}, {literal(pattern)}, 'i')"

    def absent(self, error):
        """Whether a query failed because the table is not there."""
        return isinstance(error, duckdb.CatalogException)

    def raw_state(self, out):
        tables = sorted({t for s, t, *_ in self.columns(out) if s == "raw"})
        return {f"raw.{t}": self.query(out, f'select * from raw."{t}" order by all') for t in tables}

    def logical(self, out, schema):
        return schema

    def unsafe(self, out, new, base):
        return []

    def clean(self, ticket_dir):
        pass

    def usage(self):
        return {}

    def env(self):
        return {}


class Warehouse:
    """A shared server. Each build has its own schemas there, and the SQL is read before it runs, because nothing else
    keeps a query inside them. An engine says how to connect, list, clean and compare."""
    guards = True
    sql_help = ("Name tables exactly as listed below, always with their schema. Only those tables can be read, "
                "and information_schema is not available. ")
    build_help = ""  # what the builder must know about dbt on this warehouse
    dialect = catalog = None  # sqlglot's name for the SQL, and the only database that may be named in it
    max_name = 255  # the longest schema name the server keeps
    guarded = ()  # settings that would let a model reach outside its build
    forbidden_functions = None  # a pattern
    function_schemas = ()  # where functions with a schema in front may come from

    can_sample = False
    sampled = False  # whether raw.* means the sample right now

    @property
    def has_sample(self):
        return self.can_sample and "sample" in self.c

    @property
    def real_sources(self):
        """Raw schemas that may be read: their name in tickets, and their name in the warehouse."""
        return self.c.get("sources") or {"raw": self.c["raw_schema"]}

    @property
    def sources(self):
        return self.sample_schemas if self.sampled else self.real_sources

    @property
    def sample_schemas(self):
        return {name: self.space(project().state / "sample" / name) for name in self.real_sources}

    def check_names(self):
        """Stop on a bad setting. These names end up in SQL."""
        if "sample" in self.c and not self.can_sample:
            raise Stop("engine.sample only works with Postgres for now.")
        if not isinstance(self.sources, dict):
            raise Stop("engine.sources lists the raw schemas as `name in tickets: name in the warehouse`.")
        for k, v in {"schema_prefix": self.c["schema_prefix"], **{f"sources.{k}": v for k, v in self.sources.items()}}.items():
            if not re.fullmatch(r"[a-z][a-z0-9_]*", str(v)):
                raise Stop(f"engine.{k} may only hold lowercase letters, digits and underscores.")
        for k in self.sources:
            if not re.fullmatch(r"[a-z][a-z0-9_]*", str(k)) or (k + "_").startswith(LOGICAL + "_"):
                raise Stop(f"engine.sources: tickets cannot call a raw schema {k}.")

    def space(self, folder):
        """The start of every schema name that belongs to a folder of the factory's state.

        Parts are joined by two underscores, which no part can contain, so projects and tickets cannot overlap.
        """
        parts = [re.sub(r"[^a-z0-9]+", "_", p.lower()) for p in folder.relative_to(project().state).parts]
        name = re.sub(r"[^a-z0-9]+", "_", project().name.lower())
        # Runs of the same ticket on two machines stay apart if each has its own namespace. They share production and the sample.
        if (own := os.environ.get("FACTORY_NAMESPACE")) and parts[0] in ("runs", "drafts", "watch"):
            if not re.fullmatch(r"[a-z0-9]+", own):
                raise Stop("FACTORY_NAMESPACE may only hold lowercase letters and digits.")
            name = f"{name}__{own}"
        # The project and the ticket. What follows them is short.
        head = "__".join([self.c["schema_prefix"], name, *parts[:2]]).replace("__runs__", "__run_")
        room = self.max_name - 33  # for the build and the schema names of the dbt project
        if len(head) > room:
            # The server would cut a longer name by itself, and two builds could end up in the same schema.
            head = f"{head[:room - 9].rstrip('_')}_{hashlib.sha256(head.encode()).hexdigest()[:8]}"
        return "__".join([head, *parts[2:]])

    def owned(self, folder, name):
        """Whether a schema was made for this build, or for any build of this ticket."""
        space, whole_ticket = self.space(folder), folder.parent.name == "runs"
        return name.startswith(space + "__") if whole_ticket else (name + "_").startswith(space + "_")

    def physical(self, out, schema):
        if schema in self.sources:
            return self.sources[schema]
        if schema == LOGICAL or schema.startswith(LOGICAL + "_"):
            return self.space(out) + schema.removeprefix(LOGICAL)
        raise Refused(f"{schema or 'a table without a schema'} is not part of this build. "
                      f"Use {', '.join(f'{s}.*' for s in self.sources)} and {LOGICAL}_*.*")

    def logical(self, out, schema):
        for name, real in self.sources.items():
            if schema == real:
                return name
        space = self.space(out)
        return LOGICAL + schema.removeprefix(space) if (schema + "_").startswith(space + "_") else schema

    def fold(self, identifier):
        """The name that the server takes a schema in SQL for, written the way the factory writes names."""
        return identifier.name

    def stored(self, schema):
        """How the server itself writes one of the factory's names."""
        return schema

    def reads(self, sql):
        """Parse one SELECT and return it with the tables it reads, or refuse it."""
        exp = self.sqlglot.exp
        statements = [s for s in self.sqlglot.parse(sql, read=self.dialect) if s]
        if len(statements) != 1 or not isinstance(statements[0], exp.Query):
            raise Refused("Only a single SELECT is allowed")
        tree, found = statements[0], []
        if banned := next(tree.find_all(exp.DML, exp.DDL, exp.Command, exp.TableFromRows, exp.Into, exp.Lock), None):
            if not isinstance(banned, exp.Query):
                raise Refused(f"{banned.key} is not allowed")
        for f in tree.find_all(exp.Anonymous):
            if f.name.lower() in ("table", "query") or self.forbidden_functions and re.fullmatch(self.forbidden_functions, f.name, re.I):
                raise Refused(f"The function {f.name} is not allowed")
        for d in tree.find_all(exp.Dot):
            if isinstance(d.expression, exp.Func) and d.this.name.lower() not in self.function_schemas:
                raise Refused(f"The function {d.sql()[:80]} belongs to a schema, and may read tables this check cannot see")
        ctes = {c.alias.lower() for c in tree.find_all(exp.CTE)}
        for t in tree.find_all(exp.Table):
            if not isinstance(t.this, exp.Identifier):
                raise Refused(f"{t.sql()[:80]} is not a plain table")
            if t.catalog and self.fold(t.args["catalog"]).lower() != self.catalog:
                raise Refused(f"The catalog {t.catalog} is not allowed")
            if t.db or t.name.lower() not in ctes:
                found.append(t)
        return tree, found

    def translate(self, out, sql):
        exp = self.sqlglot.exp
        tree, tables = self.reads(sql)
        for t in tables:
            t.set("db", exp.to_identifier(self.stored(self.physical(out, t.db.lower())), quoted=True))
        for c in tree.find_all(exp.Column):
            if c.db:
                c.set("db", exp.to_identifier(self.stored(self.physical(out, c.db.lower())), quoted=True))
        return tree.sql(dialect=self.dialect)

    def bounded(self, out, sql, rows):
        """A person's query with its tables found, and never more than so many rows."""
        exp = self.sqlglot.exp
        tree = self.sqlglot.parse_one(self.translate(out, sql), read=self.dialect)
        limit = tree.args.get("limit")
        size = limit and (limit.expression if isinstance(limit, exp.Limit) else None)
        if not limit or isinstance(size, exp.Literal) and size.name.isdigit() and int(size.name) > rows:
            tree = tree.limit(rows)
        elif not (isinstance(size, exp.Literal) and size.name.isdigit()):
            tree = exp.select("*").from_(tree.subquery("q")).limit(rows)
        return tree.sql(dialect=self.dialect)

    def misplaced(self, out, new):
        """Whatever dbt would write outside this build, for example because the project has its own generate_schema_name."""
        problems, space = [], self.space(out)
        for n in new["nodes"].values():
            if n["resource_type"] not in ("model", "seed", "snapshot"):
                continue
            if not (n["schema"].lower() + "_").startswith(space + "_"):
                problems.append(f"{n['name']}: would be written to {n['schema']}, which is not part of this build")
            elif len(n["schema"]) > self.max_name:
                problems.append(f"{n['name']}: the schema name {n['schema']} is longer than {self.max_name} characters")
        return problems

    def unsafe(self, out, new, base):
        """There is no sandbox: a model could read any table the user can. So look at the compiled SQL first."""
        problems, space = self.misplaced(out, new), self.space(out)
        for key, n in new["nodes"].items():
            if n["resource_type"] not in ("model", "test", "snapshot"):
                continue
            old = base["nodes"].get(key, {}).get("config", {})
            for k in self.guarded:
                if (v := n["config"].get(k)) and v != old.get(k):
                    problems.append(f"{n['name']}: setting `{k}` needs a person")
            try:
                for t in self.reads(n.get("compiled_code") or "")[1]:
                    db = self.fold(t.args["db"]) if t.db else ""
                    if db not in self.sources.values() and not (db + "_").startswith(space + "_"):
                        problems.append(f"{n['name']}: reads {db or '?'}.{t.name}, which is not in this build")
            except (self.sqlglot.errors.SqlglotError, Refused) as e:
                problems.append(f"{n['name']}: {str(e).splitlines()[0]}")
        return problems

    def quote(self, name):
        return quoted(name)

    def env(self):
        """What dbt needs to sign in, besides its profile."""
        return {}


def literal(text):
    return "'" + text.replace("'", "''") + "'"


def quoted(name):
    return '"' + name.replace('"', '""') + '"'


class Athena(Warehouse):
    """One group of Glue databases per build. Raw tables are read where they are and never copied per build."""
    name, dialect, catalog = "Athena (Trino)", "athena", "awsdatacatalog"
    # Settings that would let a model write outside its build or change who can read it.
    guarded = ("external_location", "s3_data_dir", "s3_data_naming", "s3_tmp_table_dir", "lf_tags_config",
               "lf_inherited_tags", "lf_grants", "grants", "pre-hook", "post-hook", "database", "work_group")

    def __init__(self, config):
        try:
            import boto3
            import botocore.exceptions
            import pyathena
            import sqlglot
        except ImportError:
            raise Stop("Athena support is not installed. Run `uv add 'dbt-factory[athena]'`.")
        if missing := [k for k in ("region", "s3_dir", "schema_prefix") if not config.get(k)]:
            raise Stop(f"engine in factory/policy.yml needs: {', '.join(missing)}")
        if not config.get("raw_schema") and not config.get("sources"):
            raise Stop("engine in factory/policy.yml needs: raw_schema")
        if not re.fullmatch(r"s3://[^/]+/.*[^/].*", config["s3_dir"]):
            raise Stop("engine.s3_dir must be a folder in a bucket, not a whole bucket.")
        self.c, self.s3_dir, self.sqlglot = config, config["s3_dir"].rstrip("/"), sqlglot
        self.check_names()
        self.workgroup = config.get("workgroup", "primary")
        # Another machine may sign in another way: FACTORY_AWS_PROFILE names its profile, or is empty for the default.
        config["aws_profile"] = os.environ.get("FACTORY_AWS_PROFILE", config.get("aws_profile")) or None
        self.session = boto3.Session(profile_name=config["aws_profile"], region_name=config["region"])
        self.con = pyathena.connect(session=self.session, region_name=config["region"], work_group=self.workgroup,
                                    s3_staging_dir=f"{self.s3_dir}/results/", schema_name=next(iter(self.sources.values())),
                                    poll_interval=0.3)
        self.glue, self.s3 = self.session.client("glue"), self.session.client("s3")
        self.Error = (pyathena.Error, sqlglot.errors.SqlglotError, Refused)
        self.AwsError = (botocore.exceptions.BotoCoreError, botocore.exceptions.ClientError)
        self.queries = self.scanned = 0

    def databases(self, folder):
        found = []
        for page in self.glue.get_paginator("get_databases").paginate():
            found += [d["Name"] for d in page["DatabaseList"] if self.owned(folder, d["Name"])]
        return [d for d in found if d not in self.sources.values()]

    def tables(self, database):
        return [t for page in self.glue.get_paginator("get_tables").paginate(DatabaseName=database) for t in page["TableList"]]

    def prepare(self, out, raw_dir):
        for schema in self.sources.values():
            try:
                raw = self.tables(schema)
            except self.glue.exceptions.EntityNotFoundException:
                raw = []
            except self.AwsError as e:
                raise Stop(f"AWS refused the connection. Is the session for this profile still valid?\n{e}")
            if not raw:
                raise Stop(f"There are no tables in {schema}. Run `uv run factory load-raw` to copy the CSV files there.")
        if {"runs", "drafts"} & set(out.relative_to(project().state).parts):
            self.clean(out)

    def clean(self, folder):
        """Remove a build's databases and files. Only ever touches names and paths the factory made."""
        try:
            for d in self.databases(folder):
                self.glue.delete_database(Name=d)
                self.delete_files(f"{self.s3_dir}/data/{d}/")
            self.delete_files(self.results(folder).rstrip("/") + ("__" if folder.parent.name == "runs" else "/"))
        except self.AwsError as e:
            raise Stop(f"Could not remove the tables of this run ({self.space(folder)}_*).\n{e}")

    def results(self, folder):
        """Where Athena leaves the result files of a build's queries."""
        return f"{self.s3_dir}/results/{self.space(folder)}/"

    def delete_files(self, url):
        bucket, prefix = url.removeprefix("s3://").split("/", 1)
        for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            if keys := [{"Key": o["Key"]} for o in page.get("Contents", [])]:
                self.s3.delete_objects(Bucket=bucket, Delete={"Objects": keys, "Quiet": True})

    def load_raw(self, raw_dir, tmp):
        """Copy the sample CSV files to the raw schema, once. DuckDB works out the column types."""
        types = {"BIGINT": "bigint", "INTEGER": "int", "DOUBLE": "double", "BOOLEAN": "boolean", "DATE": "date",
                 "TIMESTAMP": "timestamp", "VARCHAR": "string"}
        schema, files = self.physical(None, "raw"), sorted(raw_dir.glob("*.csv"))
        if not files:
            raise Stop(f"There are no CSV files in {raw_dir}.")
        self.run_ddl(f"create schema if not exists `{schema}`")
        existing, tmp = {t["Name"] for t in self.tables(schema)}, Path(tmp)
        tmp.mkdir(parents=True, exist_ok=True)
        for f in files:
            if not re.fullmatch(r"[a-z][a-z0-9_]*", f.stem):
                raise Stop(f"{f.name}: name the file in lowercase, because it becomes a table name.")
            if f.stem in existing:
                yield f"kept     {schema}.{f.stem} (already there)"
                continue
            parquet = tmp / f"{f.stem}.parquet"
            with duckdb.connect() as con:
                rel = con.read_csv(str(f))
                cols = [(c, types.get(str(t), "string")) for c, t in zip(rel.columns, rel.types)]
                picked = ", ".join(f'"{c}"' + ("::varchar" if t == "string" else "") + f' as "{c}"' for c, t in cols)
                rel.project(picked).write_parquet(str(parquet))
                rows = rel.count("*").fetchall()[0][0]
            url = f"{self.s3_dir}/raw/{f.stem}/"
            bucket, prefix = url.removeprefix("s3://").split("/", 1)
            self.s3.upload_file(str(parquet), bucket, f"{prefix}data.parquet")
            spec = ", ".join(f"`{c}` {t}" for c, t in cols)
            self.run_ddl(f"create external table `{schema}`.`{f.stem}` ({spec}) stored as parquet location '{url}'")
            yield f"created  {schema}.{f.stem} ({rows} rows)"

    def run_ddl(self, sql):
        with self.con.cursor() as cur:
            cur.execute(sql)

    def profile(self, out):
        p = {"type": "athena", "database": "awsdatacatalog", "schema": self.space(out), "region_name": self.c["region"],
             "work_group": self.workgroup, "s3_staging_dir": self.results(out), "s3_data_dir": f"{self.s3_dir}/data/",
             "s3_data_naming": "schema_table_unique", "threads": self.c.get("threads", 4), "num_retries": 1}
        return p | ({"aws_profile_name": self.c["aws_profile"]} if self.c.get("aws_profile") else {})

    def query(self, out, sql, limit=None):
        return self.execute(out, self.translate(out, sql), limit)

    def execute(self, out, sql, limit=None):
        with self.con.cursor() as cur:
            cur.execute(sql, s3_staging_dir=self.results(out))
            self.queries += 1
            self.scanned += cur.data_scanned_in_bytes or 0
            rows = cur.fetchmany(limit) if limit else cur.fetchall()
            return [d[0] for d in cur.description], rows

    def columns(self, out):
        return [(self.logical(out, d), t["Name"], c["Name"], c["Type"])
                for d in [*self.sources.values(), *self.databases(out)] for t in self.tables(d)
                for c in t.get("StorageDescriptor", {}).get("Columns", []) + t.get("PartitionKeys", [])]

    def as_text(self, col, dtype):
        return col if dtype.lower().startswith(("varchar", "string", "char")) else f"json_format(cast({col} as json))"

    def matches(self, text, pattern):
        return f"regexp_like({text}, {literal('(?i)' + pattern)})"

    def absent(self, error):
        return any(code in str(error) for code in ("TABLE_NOT_FOUND", "SCHEMA_NOT_FOUND"))

    def raw_state(self, out):
        """A checksum per raw table, worked out by Athena."""
        cols = {}
        for schema, table, col, _ in self.columns(out):
            if schema in self.sources:
                cols.setdefault((schema, table), []).append(f'"{col}"')
        return {f"{s}.{t}": self.query(out, f'select count(*) as n, checksum(row({", ".join(c)})) as h from {s}."{t}"')[1]
                for (s, t), c in cols.items()}

    def look(self, out, sql, rows, seconds):
        """Athena has no time limit per query. The workgroup's limit on scanned data is the guard."""
        return self.execute(out, self.bounded(out, sql, rows), rows)

    def estimate(self, out, sql):
        """Athena checks the SQL for free, but does not say how much it would scan."""
        self.execute(out, f"explain {self.translate(out, sql)}")
        return {"tables": sorted({f"{t.db}.{t.name}" for t in self.reads(sql)[1]})}

    def env(self):
        """How dbt signs in to AWS when there is no profile, as on a server. Agents may not use env_var in models."""
        return {k: v for k, v in os.environ.items() if k.startswith("AWS_")}

    def usage(self):
        return {"queries": self.queries, "scanned_mb": round(self.scanned / 1e6, 3)}


class Refused(Exception):
    """A query that reaches outside the build."""
