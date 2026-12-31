# Decisions

Why the factory works the way it does with warehouses. Newest first.

## Warehouses beyond DuckDB (2026-12-31)

1. **Postgres first, then BigQuery and Snowflake.** Postgres can be tested for free on every change, on a real server. The order of the other two is open.
2. **A sample lives in the warehouse**, in a small schema of its own, not in a DuckDB file. Models then run in the SQL they ship in, and no data leaves the warehouse. Not built yet.
3. **No SQL translator of our own.** Models stay in the warehouse's SQL. In a trial, 50 of 56 warehouse expressions ran on DuckDB after translation, and some gave wrong answers without an error. We wait for dbt's own local mode.
4. **With a sample, the changed models and everything that depends on them are built on the full data before the pull request.** A sample alone can hide a problem. Not built yet.
5. **Claude writes SQL for questions about the warehouse. A local model may be used on the sample.** Not built yet.
6. **Personal data is masked inside the warehouse**, before a sample row is stored. Not built yet.
7. **A question to the warehouse shows its SQL and cost, and waits for a click.** Not built yet.

### What that meant for the code

- **One shared `Warehouse` class.** It holds what must be equally strict everywhere: which tables a query may read, how builds are named, and what stops a build. An engine only says how to connect, list, clean and compare. DuckDB keeps its own class, because it has a real sandbox.
- **Schema names hold the project name.** Two projects with the same `schema_prefix` and ticket id used to delete each other's tables. Names that are too long for the server are shortened with a hash, because Postgres cuts them without a word.
- **A check that cannot look must stop, not pass.** The personal data check now searches every column type except those that cannot hold text. A model that dbt built but the factory cannot find stops the run instead of counting as "no change". Before the first write, the factory checks that dbt would only write to its own schemas.
- **The database is the last fence.** Reading SQL cannot catch everything, so the factory refuses Postgres superusers and asks for a role that can only read the raw schemas.
- **Secrets stay out of the project.** `factory/policy.yml` is read by agents, so a password in it is an error. dbt gets it in a `DBT_ENV_SECRET_` variable, which it hides in logs and which models cannot read.
