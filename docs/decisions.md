# Decisions

Why the factory works the way it does with warehouses. Newest first.

## Airflow (2026-12-31)

1. **One task does a whole ticket.** The steps share a worktree and built tables, and repeat up to three times. Only the pushed branch goes to the next task, so workers do not need a shared disk for it.
2. **What must survive a worker is what was paid for.** Each answer from Claude is saved as soon as it is in, and used again only if the files are still the same. A session that was cut off counts for its full cap.
3. **The DAG never merges.** Merging the pull request is the approval.
4. **Airflow 2.8 is the oldest version.** It is the first with file storage that several workers can share. Airflow 2 cannot wait for a person, so there a question ends the run and links to a form that is already filled in.
5. **Each run has a namespace for its builds** (`FACTORY_NAMESPACE`), so a run on a worker and one on a laptop cannot remove each other's tables. Production and the sample are shared, because there is one of each.
6. **dbt-factory stays out of Airflow's own Python**, and the GitHub token stays out of the factory, where Claude and dbt run.

## Warehouses beyond DuckDB (2026-12-31)

1. **Postgres first, then BigQuery and Snowflake.** Postgres can be tested for free on every change, on a real server. BigQuery came second, because a free stand-in runs dbt's real SQL for it.
2. **A sample lives in the warehouse**, in a small schema of its own, not in a DuckDB file. Models then run in the SQL they ship in, and no data leaves the warehouse.
3. **No SQL translator of our own.** Models stay in the warehouse's SQL. In a trial, 50 of 56 warehouse expressions ran on DuckDB after translation, and some gave wrong answers without an error. We wait for dbt's own local mode.
4. **With a sample, the changed models and everything that depends on them are built on the full data before the pull request.** A sample alone can hide a problem.
5. **Claude writes SQL for questions about the warehouse. A local model may be used too**, with `--local`. Both get names and descriptions, never rows.
6. **Personal data is masked inside the warehouse**, before a sample row is stored.
7. **A question to the warehouse shows its SQL and cost, and waits for a click.** `factory ask` never runs what it wrote; `factory query` is a separate step.

### What that meant for the code

- **One shared `Warehouse` class.** It holds what must be equally strict everywhere: which tables a query may read, how builds are named, and what stops a build. An engine only says how to connect, list, clean and compare. DuckDB keeps its own class, because it has a real sandbox.
- **Schema names hold the project name.** Two projects with the same `schema_prefix` and ticket id used to delete each other's tables. Names that are too long for the server are shortened with a hash, because Postgres cuts them without a word.
- **A check that cannot look must stop, not pass.** The personal data check now searches every column type except those that cannot hold text. A model that dbt built but the factory cannot find stops the run instead of counting as "no change". Before the first write, the factory checks that dbt would only write to its own schemas.
- **The database is the last fence.** Reading SQL cannot catch everything, so the factory refuses Postgres superusers and asks for a role that can only read the raw schemas.
- **Secrets stay out of the project.** `factory/policy.yml` is read by agents, so a password in it is an error. dbt gets it in a `DBT_ENV_SECRET_` variable, which it hides in logs and which models cannot read.

### The sample

- **dbt reads the project first, then the factory changes the schema of each source in memory.** dbt supports being given a project it has already read. The other ways need a macro in the project or a change to its files.
- **Rows go down from one main table, then up.** Picking rows per table breaks joins. Starting at payments would leave out orders without a payment, and orders with only some of their payments.
- **Columns are followed from a model back to its raw table only through plain copies** (`id as order_id`, a cast, a CTE). Anything else is reported, not guessed.
- **Masks use a random salt that is thrown away.** With a plain hash, anyone could hash a known email and look for it. An email becomes another email, so the personal data check still works on the sample.
- **All rows are compared by the server** on all data, because they may not fit in memory.

### BigQuery

Nobody here uses BigQuery yet, so it was built against [bigquery-emulator](https://github.com/goccy/bigquery-emulator), an open source stand-in. `tests/bigquery_stand_in.py` lists where that one answers differently, and corrects it.

- **Not proven on the real service:** sign-in, impersonation, the roles in the README, the dry run fence, the cost limit and the time limit. The tests only show that the factory asks for them.
- **A dry run comes before each of the factory's own queries.** BigQuery has no read-only session. A dry run is free and says what kind of statement it is and which tables it reads, so it is a second opinion on our own reading of the SQL.
- **Raw tables must be in the same project as the builds.** Tables are then always `dataset.table`, and any name with a project in it can be refused.
- **Only table names change in a query, inside its own text.** sqlglot reads the SQL, but writes `numeric(10, 2)` back as `numeric`. That no longer rounds, so a check could give another answer.
- **Google's tools do the sign-in.** The factory never asks for a key, and agents never see one.
- **100 GB per query unless you say otherwise.** Large enough for most models, small enough that a mistake costs little.

### Snowflake

Nobody here uses Snowflake yet either, so it was built against [fakesnow](https://github.com/tekumara/fakesnow), an open source stand-in. `tests/snowflake_stand_in.py` lists what that one lacks, and fills it in.

- **Not proven on the real service:** sign-in with a key or a token, the grants in the README, the check for secondary roles, the estimate from `explain`, how changes to raw tables are noticed, and the time limit.
- **The role is the limit, so it must be a small one.** Snowflake has no read-only session. By default a user works with all roles it has, which would make the chosen role no limit at all, so the factory refuses that.
- **Names are written in small letters, as people and dbt write them.** Snowflake stores them in capitals. A name that really has small letters keeps its quotes, so `"raw"` cannot pass for `RAW`.
- **Keys are recommended over passwords.** Snowflake no longer lets users for services sign in with a password, and a key can stay outside the project.
