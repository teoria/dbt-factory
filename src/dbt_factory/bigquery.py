"""BigQuery: one group of datasets per build, in one project."""
import json
import os
import re

import duckdb

from .engines import Refused, Warehouse
from .util import DBT_TIMEOUT, Stop, policy, project

# Signing in is left to Google's own tools: `gcloud auth application-default login`, a key file, or the machine's account.
SIGN_IN = ("GOOGLE_APPLICATION_CREDENTIALS", "CLOUDSDK_CONFIG", "GOOGLE_CLOUD_PROJECT")
MAX_GB = 100


class BigQuery(Warehouse):
    """Raw tables are read where they are. BigQuery has no read-only session, so each query is tried first with a dry run,
    which costs nothing and says what kind of statement it is, and what it would read."""
    name, dialect = "BigQuery (GoogleSQL)", "bigquery"
    guarded = ("database", "project", "grants", "grant_access_to", "pre-hook", "post-hook", "sql_header", "kms_key_name", "gcs_bucket",
               "storage_uri", "base_location", "catalog", "catalog_name", "submission_method", "reservation")
    # They send data to a model, another database, or are only useful to look around.
    forbidden_functions = r"external_query|ai_\w+|ml_\w+|appends|changes|vector_search|search"
    function_schemas = ("safe", "net", "hll_count")
    sql_help = Warehouse.sql_help + "Do not use INFORMATION_SCHEMA, and use unnest() to read arrays. "

    def __init__(self, config):
        try:
            import google.auth
            import google.cloud.bigquery as bigquery
            import sqlglot
            from google.api_core import exceptions
            from google.auth.exceptions import GoogleAuthError
        except ImportError:
            raise Stop("BigQuery support is not installed. Run `uv add 'dbt-factory[bigquery]'`.")
        if missing := [k for k in ("project", "location", "schema_prefix") if not config.get(k)]:
            raise Stop(f"engine in factory/policy.yml needs: {', '.join(missing)}")
        if not config.get("raw_schema") and not config.get("sources"):
            raise Stop("engine in factory/policy.yml needs: raw_schema")
        if not re.fullmatch(r"[a-z][a-z0-9:.-]*[a-z0-9]", str(config["project"])):
            raise Stop("engine.project must be the id of a Google Cloud project, such as my-project-123.")
        self.max_gb = config.get("max_gb_per_query", MAX_GB)
        if type(self.max_gb) not in (int, float) or self.max_gb <= 0:
            raise Stop("engine.max_gb_per_query must be a number above 0.")
        self.c, self.bigquery, self.sqlglot = config, bigquery, sqlglot
        self.catalog = config["project"]
        self.check_names()
        self.Error = (exceptions.GoogleAPIError, GoogleAuthError, sqlglot.errors.SqlglotError, Refused)
        self.NotFound = exceptions.NotFound
        self.ServerError = (exceptions.GoogleAPIError, GoogleAuthError)
        try:
            who = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])[0]
            if account := config.get("impersonate_service_account"):
                from google.auth import impersonated_credentials
                who = impersonated_credentials.Credentials(who, account, ["https://www.googleapis.com/auth/cloud-platform"])
        except GoogleAuthError as e:
            raise Stop(f"Not signed in to Google Cloud. Run `gcloud auth application-default login`.\n{e}")
        self.client = bigquery.Client(project=config["project"], credentials=who, location=config["location"],
                                      client_options={"api_endpoint": config["api_endpoint"]} if config.get("api_endpoint") else None)
        self.queries = self.billed = 0

    def seconds(self):
        return policy().get("dbt_timeout_seconds", DBT_TIMEOUT)

    def quote(self, name):
        return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"

    def job(self, dry=False, seconds=None):
        limits = {} if dry else {"maximum_bytes_billed": int(self.max_gb * 1e9), "job_timeout_ms": int((seconds or self.seconds()) * 1000)}
        return self.bigquery.QueryJobConfig(dry_run=dry, use_query_cache=not dry, use_legacy_sql=False, labels={"app": "dbt-factory"}, **limits)

    def tried(self, out, sql):
        """A dry run. Refuses whatever is not a plain read of this build's tables, whichever way the SQL hides it."""
        job = self.client.query(sql, job_config=self.job(dry=True))
        if (job.statement_type or "SELECT") != "SELECT":
            raise Refused(f"Only a single SELECT is allowed, not {job.statement_type}")
        for t in job.referenced_tables:
            if t.project != self.catalog or t.dataset_id not in self.sources.values() and not (t.dataset_id + "_").startswith(self.space(out) + "_"):
                raise Refused(f"It reads {t.project}.{t.dataset_id}.{t.table_id}, which is not part of this build")
        return job

    def execute(self, out, sql, limit=None, seconds=None):
        self.tried(out, sql)
        job = self.client.query(sql, job_config=self.job(seconds=seconds))
        found = job.result(max_results=limit, timeout=(seconds or self.seconds()) + 10)
        self.queries += 1
        self.billed += job.total_bytes_billed or 0
        # Lists and records as text, so that rows can be counted and compared.
        return [f.name for f in found.schema], [
            tuple(json.dumps(v, default=str, ensure_ascii=False) if isinstance(v, (list, dict)) else v for v in r.values()) for r in found]

    def query(self, out, sql, limit=None):
        return self.execute(out, self.translate(out, sql), limit)

    def translate(self, out, sql):
        """Puts the real datasets in the text itself. sqlglot would write `numeric(10, 2)` back as `numeric`, which no longer rounds."""
        exp, places = self.sqlglot.exp, {}
        tree, tables = self.reads(sql)
        for n in [*tables, *(c for c in tree.find_all(exp.Column) if c.db)]:
            new = self.quote(self.physical(out, n.db.lower()))
            db, name = n.args["db"], n.this if isinstance(n, exp.Table) else n.args["table"]
            if db.meta["start"] == name.meta["start"]:  # `raw.orders`, in one pair of backticks
                new += "." + self.quote(name.name)
            places[db.meta["start"], db.meta["end"] + 1] = db.name, new
        for (start, end), (old, new) in sorted(places.items(), reverse=True):
            if old not in sql[start:end]:
                raise Refused(f"Could not find the table {old} in the text of the query")
            sql = sql[:start] + new + sql[end:]
        return sql.strip().rstrip(";")

    def look(self, out, sql, rows, seconds):
        # No `limit` is added: it would not make the query cheaper, and only so many rows are fetched.
        return self.execute(out, self.translate(out, sql), rows, seconds)

    def estimate(self, out, sql):
        """What BigQuery itself says the query would scan, and so bill."""
        job = self.tried(out, self.translate(out, sql))
        return {"tables": sorted({f"{t.db}.{t.name}" for t in self.reads(sql)[1]}),
                "mb": round((job.total_bytes_processed or 0) / 1e6, 1)}

    def reads(self, sql):
        tree, found = super().reads(sql)
        if t := next((t for t in found if t.name.upper().startswith("INFORMATION_SCHEMA")), None):
            raise Refused(f"{t.db}.{t.name} is not available")
        return tree, found

    def datasets(self, folder):
        names = [d.dataset_id for d in self.client.list_datasets()]
        return [n for n in names if self.owned(folder, n) and n not in self.sources.values()]

    def prepare(self, out, raw_dir):
        for schema in self.sources.values():
            try:
                empty = not next(iter(self.client.list_tables(schema, max_results=1)), None)
            except self.NotFound:
                empty = True
            except self.ServerError as e:
                raise Stop(f"BigQuery refused the connection. Are you signed in, and may this account read {self.catalog}?\n{e}")
            if empty:
                raise Stop(f"There are no tables in {self.catalog}.{schema}. Check the name, or run `uv run factory load-raw` to copy "
                           "the CSV files there.")
        if {"runs", "drafts"} & set(out.relative_to(project().state).parts):
            self.clean(out)

    def clean(self, folder):
        """Remove a build's datasets. Only ever touches names the factory made."""
        try:
            for name in self.datasets(folder):
                self.client.delete_dataset(name, delete_contents=True, not_found_ok=True)
        except self.ServerError as e:
            raise Stop(f"Could not remove the tables of this run ({self.space(folder)}_*).\n{e}")

    def load_raw(self, raw_dir, tmp):
        """Copy the sample CSV files to the raw dataset, once. DuckDB works out the column types."""
        types = {"BIGINT": "INT64", "INTEGER": "INT64", "DOUBLE": "FLOAT64", "BOOLEAN": "BOOL", "DATE": "DATE", "TIMESTAMP": "DATETIME"}
        schema, files = self.physical(None, "raw"), sorted(raw_dir.glob("*.csv"))
        if not files:
            raise Stop(f"There are no CSV files in {raw_dir}.")
        dataset = self.bigquery.Dataset(f"{self.catalog}.{schema}")
        dataset.location = self.c["location"]
        self.client.create_dataset(dataset, exists_ok=True)
        existing = {t.table_id for t in self.client.list_tables(schema)}
        for f in files:
            if f.stem in existing:
                yield f"kept     {schema}.{f.stem} (already there)"
                continue
            with duckdb.connect() as con:
                rel = con.read_csv(str(f))
                fields = [self.bigquery.SchemaField(c, types.get(str(t), "STRING")) for c, t in zip(rel.columns, rel.types)]
                rows = [dict(zip(rel.columns, r)) for r in rel.fetchall()]
            table = self.bigquery.Table(f"{self.catalog}.{schema}.{f.stem}", schema=fields)
            self.client.create_table(table)
            if rows:
                self.client.load_table_from_json([{k: v if v is None or isinstance(v, (bool, int, float)) else str(v) for k, v in r.items()} for r in rows],
                                                 table, job_config=self.bigquery.LoadJobConfig(schema=fields)).result()
            yield f"created  {schema}.{f.stem} ({len(rows)} rows)"

    def profile(self, out):
        extra = {k: self.c[k] for k in ("impersonate_service_account", "api_endpoint") if self.c.get(k)}
        return {"type": "bigquery", "method": "oauth", "project": self.catalog, "dataset": self.space(out), "location": self.c["location"],
                "threads": self.c.get("threads", 4), "maximum_bytes_billed": int(self.max_gb * 1e9),
                "job_execution_timeout_seconds": int(self.seconds()), **extra}

    def env(self):
        return {k: os.environ[k] for k in SIGN_IN if k in os.environ}

    def columns(self, out):
        names = [*self.sources.values(), *self.datasets(out)]
        parts = [f"select table_schema, table_name, column_name, data_type, ordinal_position from {self.quote(n)}.INFORMATION_SCHEMA.COLUMNS"
                 for n in names]
        found = self.client.query(" union all ".join(parts) + " order by 1, 2, 5", job_config=self.job()).result()
        return [(self.logical(out, s), t, c, d) for s, t, c, d, _ in (r.values() for r in found)]

    def as_text(self, col, dtype):
        return col if dtype.upper().startswith("STRING") else f"to_json_string({col})"

    def matches(self, text, pattern):
        pattern = pattern.replace("\\", "\\\\").replace("'", "\\'")
        return f"regexp_contains({text}, '(?i){pattern}')"

    def absent(self, error):
        return isinstance(error, self.NotFound)

    def raw_state(self, out):
        """When each raw table that this account could change was last changed. Reading that costs nothing."""
        found = {}
        for name, schema in self.sources.items():
            for item in self.client.list_tables(schema):
                if item.table_type != "TABLE":
                    continue
                try:
                    if not self.client.test_iam_permissions(item.reference, ["bigquery.tables.updateData"],
                                                               retry=self.bigquery.DEFAULT_RETRY.with_timeout(30)).get("permissions"):
                        continue
                except self.ServerError:
                    pass  # not known, so look
                t = self.client.get_table(item.reference)
                found[f"{name}.{item.table_id}"] = (t.num_rows, t.num_bytes, str(t.modified))
        return found

    def usage(self):
        return {"queries": self.queries, "billed_mb": round(self.billed / 1e6, 3)}
