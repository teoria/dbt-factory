"""Where the SQL runs. Tickets and checks say `raw.x` and `main_marts.y`; the engine finds the real tables.

Each build has its own folder (`out`) and, through the engine, its own set of tables, so two builds can be compared.
"""
import os
import re
from functools import cache
from pathlib import Path

import duckdb

from .util import Stop, policy, project

LOGICAL = "main"  # what dbt's target schema is called in tickets, whatever it is called in the warehouse


@cache
def engine():
    config = policy().get("engine") or {"type": "duckdb"}
    match config.get("type"):
        case "duckdb":
            return DuckDB()
        case "athena":
            return Athena(config)
    raise Stop(f"Unknown engine in factory/policy.yml: {config.get('type')}")


class DuckDB:
    """One file per build, with the raw CSV files loaded into it."""
    name, sql_help, Error = "DuckDB", "", duckdb.Error
    guards = False  # the file is the sandbox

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

    def columns(self, out):
        return self.query(out, """select table_schema, table_name, column_name, data_type
                                  from information_schema.columns order by table_schema, table_name, ordinal_position""")[1]

    def matches(self, col, pattern):
        return f"regexp_matches({col}, '{pattern}', 'i')"

    def absent(self, error):
        """Whether a query failed because the table is not there."""
        return isinstance(error, duckdb.CatalogException)

    def raw_state(self, out):
        tables = sorted({t for s, t, *_ in self.columns(out) if s == "raw"})
        return {t: self.query(out, f'select * from raw."{t}" order by all') for t in tables}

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


class Athena:
    """One group of Glue databases per build. Raw tables are read where they are and never copied per build."""
    name, guards = "Athena (Trino)", True
    sql_help = ("Name tables exactly as listed below, always with their schema. Only those tables can be read, "
                "and information_schema is not available. ")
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
        if missing := [k for k in ("region", "s3_dir", "raw_schema", "schema_prefix") if not config.get(k)]:
            raise Stop(f"engine in factory/policy.yml needs: {', '.join(missing)}")
        for k in ("raw_schema", "schema_prefix"):
            if not re.fullmatch(r"[a-z][a-z0-9_]*", config[k]):
                raise Stop(f"engine.{k} may only hold lowercase letters, digits and underscores.")
        if not re.fullmatch(r"s3://[^/]+/.*[^/].*", config["s3_dir"]):
            raise Stop("engine.s3_dir must be a folder in a bucket, not a whole bucket.")
        self.c, self.s3_dir, self.sqlglot = config, config["s3_dir"].rstrip("/"), sqlglot
        self.workgroup = config.get("workgroup", "primary")
        # Another machine may sign in another way: FACTORY_AWS_PROFILE names its profile, or is empty for the default.
        config["aws_profile"] = os.environ.get("FACTORY_AWS_PROFILE", config.get("aws_profile")) or None
        self.session = boto3.Session(profile_name=config["aws_profile"], region_name=config["region"])
        self.con = pyathena.connect(session=self.session, region_name=config["region"], work_group=self.workgroup,
                                    s3_staging_dir=f"{self.s3_dir}/results/", schema_name=config["raw_schema"],
                                    poll_interval=0.3)
        self.glue, self.s3 = self.session.client("glue"), self.session.client("s3")
        self.Error = (pyathena.Error, sqlglot.errors.SqlglotError, Refused)
        self.AwsError = (botocore.exceptions.BotoCoreError, botocore.exceptions.ClientError)
        self.queries = self.scanned = 0

    def space(self, folder):
        """The start of every schema name that belongs to a folder of the factory's state.

        Parts are joined by two underscores, which a ticket id can never contain, so tickets cannot overlap.
        """
        parts = [re.sub(r"[^a-z0-9]+", "_", p.lower()) for p in folder.relative_to(project().state).parts]
        # Runs of the same ticket on two machines, or in two projects, stay apart if each has its own namespace.
        if (own := os.environ.get("FACTORY_NAMESPACE")) and parts[0] != "prod":
            if not re.fullmatch(r"[a-z0-9]+", own) or own in ("runs", "drafts", "watch", "prod"):
                raise Stop("FACTORY_NAMESPACE may only hold lowercase letters and digits.")
            parts.insert(0, own)
        return "__".join([self.c["schema_prefix"], *parts]).replace("__runs__", "__run_")

    def owned(self, folder, name):
        """Whether a schema was made for this build, or for any build of this ticket."""
        space, whole_ticket = self.space(folder), folder.parent.name == "runs"
        return name.startswith(space + "__") if whole_ticket else (name + "_").startswith(space + "_")

    def databases(self, folder):
        found = []
        for page in self.glue.get_paginator("get_databases").paginate():
            found += [d["Name"] for d in page["DatabaseList"] if self.owned(folder, d["Name"])]
        return [d for d in found if d != self.c["raw_schema"]]

    def tables(self, database):
        return [t for page in self.glue.get_paginator("get_tables").paginate(DatabaseName=database) for t in page["TableList"]]

    def prepare(self, out, raw_dir):
        try:
            raw = self.tables(self.c["raw_schema"])
        except self.glue.exceptions.EntityNotFoundException:
            raw = []
        except self.AwsError as e:
            raise Stop(f"AWS refused the connection. Is the session for this profile still valid?\n{e}")
        if not raw:
            raise Stop(f"There are no tables in {self.c['raw_schema']}. Run `uv run factory load-raw` to copy the CSV files there.")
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
        schema, files = self.c["raw_schema"], sorted(raw_dir.glob("*.csv"))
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

    def physical(self, out, schema):
        if schema == "raw":
            return self.c["raw_schema"]
        if schema == LOGICAL or schema.startswith(LOGICAL + "_"):
            return self.space(out) + schema.removeprefix(LOGICAL)
        raise Refused(f"{schema or 'a table without a schema'} is not part of this build. Use raw.* and {LOGICAL}_*.*")

    def logical(self, out, schema):
        if schema == self.c["raw_schema"]:
            return "raw"
        space = self.space(out)
        return LOGICAL + schema.removeprefix(space) if (schema + "_").startswith(space + "_") else schema

    def reads(self, sql):
        """Parse one SELECT and return it with the tables it reads, or refuse it."""
        exp = self.sqlglot.exp
        statements = [s for s in self.sqlglot.parse(sql, read="athena") if s]
        if len(statements) != 1 or not isinstance(statements[0], exp.Query):
            raise Refused("Only a single SELECT is allowed")
        tree, found = statements[0], []
        if banned := next(tree.find_all(exp.DML, exp.DDL, exp.Command, exp.TableFromRows, exp.Into), None):
            if not isinstance(banned, exp.Query):
                raise Refused(f"{banned.key} is not allowed")
        if any(f.name.lower() in ("table", "query") for f in tree.find_all(exp.Anonymous)):
            raise Refused("Table functions are not allowed")
        ctes = {c.alias.lower() for c in tree.find_all(exp.CTE)}
        for t in tree.find_all(exp.Table):
            if not isinstance(t.this, exp.Identifier):
                raise Refused(f"{t.sql()[:80]} is not a plain table")
            if t.catalog and t.catalog.lower() != "awsdatacatalog":
                raise Refused(f"The catalog {t.catalog} is not allowed")
            if t.db or t.name.lower() not in ctes:
                found.append(t)
        return tree, found

    def translate(self, out, sql):
        exp = self.sqlglot.exp
        tree, tables = self.reads(sql)
        for t in tables:
            t.set("db", exp.to_identifier(self.physical(out, t.db.lower()), quoted=True))
        for c in tree.find_all(exp.Column):
            if c.db:
                c.set("db", exp.to_identifier(self.physical(out, c.db.lower()), quoted=True))
        return tree.sql(dialect="athena")

    def query(self, out, sql, limit=None):
        with self.con.cursor() as cur:
            cur.execute(self.translate(out, sql), s3_staging_dir=self.results(out))
            self.queries += 1
            self.scanned += cur.data_scanned_in_bytes or 0
            rows = cur.fetchmany(limit) if limit else cur.fetchall()
            return [d[0] for d in cur.description], rows

    def columns(self, out):
        return [(self.logical(out, d), t["Name"], c["Name"], c["Type"])
                for d in [self.c["raw_schema"], *self.databases(out)] for t in self.tables(d)
                for c in t.get("StorageDescriptor", {}).get("Columns", []) + t.get("PartitionKeys", [])]

    def matches(self, col, pattern):
        return f"regexp_like({col}, '(?i){pattern}')"

    def absent(self, error):
        return any(code in str(error) for code in ("TABLE_NOT_FOUND", "SCHEMA_NOT_FOUND"))

    def raw_state(self, out):
        """A checksum per raw table, worked out by Athena."""
        cols = {}
        for schema, table, col, _ in self.columns(out):
            if schema == "raw":
                cols.setdefault(table, []).append(f'"{col}"')
        return {t: self.query(out, f'select count(*) as n, checksum(row({", ".join(c)})) as h from raw."{t}"')[1]
                for t, c in cols.items()}

    def unsafe(self, out, new, base):
        """Athena has no sandbox: a model could read any table the AWS user can. So look at the compiled SQL first."""
        problems, space = [], self.space(out)
        for key, n in new["nodes"].items():
            if n["resource_type"] not in ("model", "test", "snapshot"):
                continue
            old = base["nodes"].get(key, {}).get("config", {})
            for k in self.guarded:
                if (v := n["config"].get(k)) and v != old.get(k):
                    problems.append(f"{n['name']}: setting `{k}` needs a person")
            try:
                for t in self.reads(n.get("compiled_code") or "")[1]:
                    if t.db != self.c["raw_schema"] and not (t.db + "_").startswith(space + "_"):
                        problems.append(f"{n['name']}: reads {t.db or '?'}.{t.name}, which is not in this build")
            except (self.sqlglot.errors.SqlglotError, Refused) as e:
                problems.append(f"{n['name']}: {str(e).splitlines()[0]}")
        return problems

    def env(self):
        """How dbt signs in to AWS when there is no profile, as on a server. Agents may not use env_var in models."""
        return {k: v for k, v in os.environ.items() if k.startswith("AWS_")}

    def usage(self):
        return {"queries": self.queries, "scanned_mb": round(self.scanned / 1e6, 3)}


class Refused(Exception):
    """A query that reaches outside the build."""
