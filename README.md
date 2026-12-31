# dbt-factory

Write a data ticket. AI agents make the dbt change, a plain Python program checks it, and you approve anything risky.

dbt-factory is a command you install in a dbt project. It is a small ASDLC (agentic software development life cycle) factory: work goes in as a ticket and comes out as a tested commit.

- **You say what "done" means, in SQL.** Each ticket has queries that return the wrong rows. The change is finished when they return nothing.
- **Agents don't grade their own work.** Every change is built and checked by code, then a second agent tries to break it.
- **Changes to existing numbers wait for a person.** You get one page with the plan, the checks, the rows that changed and the diff.

> **Early version.** It works with DuckDB and raw data in CSV files. Support for [Postgres](#use-postgres), [BigQuery](#use-bigquery), [Snowflake](#use-snowflake) and [Amazon Athena](#use-amazon-athena) is experimental. It does not use your existing dbt profile yet.

## See it work

This ticket fixes revenue that counts failed payments:

```console
$ uv run factory run DATA-102

DATA-102: Order amounts include failed payments
  plan
  round 1: build
    pass  Scope: 2 files, all in scope
    pass  SQL lint: SQL style is clean
    pass  dbt build: Done. PASS=27 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=27
    pass  Test coverage: Changed models are described and tested
    pass  Personal data: None found outside staging
    pass  Ticket checks: All 1 ticket checks pass
    pass  Blast radius: 1 existing models changed, all expected
    pass  Independent test: 6 attempts to break it, none worked
  -> awaiting_approval: fct_orders already exists and its output changes
     read it: uv run factory review DATA-102
     then: uv run factory approve DATA-102 --by YOU
```

To try it yourself, clone [dbt-factory-example](https://github.com/teoria/dbt-factory-example), a small made-up shop with four open tickets.

## Install

You need:

- [uv](https://docs.astral.sh/uv/) and git
- [Claude Code](https://code.claude.com/docs/en/setup), signed in. The agents run on your account.
- A dbt project committed to git. It can be a folder inside a bigger repository.

In the dbt project:

```bash
uv add dbt-factory
uv run factory init
```

If there is no `pyproject.toml` yet, run `uv init --bare` first.

`init` adds four files and never overwrites one you have. Read them, change them to fit your project, and commit them.

| File | What it holds |
|---|---|
| `factory/policy.yml` | Where the raw CSV files are, which files agents may change, what needs approval, and limits on cost |
| `factory/agent_rules.md` | How your team writes dbt |
| `factory/tickets/EXAMPLE-1.yml` | A ticket to copy |
| `.sqlfluff` | SQL style for the linter |

## Your first ticket

Save this as `factory/tickets/DATA-102.yml`. The file name and `id` must match.

```yaml
id: DATA-102
title: Order amounts include failed payments
type: bug
status: ready                 # draft tickets are refused
problem: >
  Finance sees more revenue in fct_orders than the bank received. Some orders show double the real
  amount. An order's amount must count only payments that succeeded, and be 0 when nothing was paid.
may_change: [fct_orders]      # existing models whose data may change
done_when:                    # SQL that returns the rows that are WRONG
  - text: Every order amount equals its successful payments
    sql: |
      with truth as (
        select o.id, coalesce(sum(p.amount_cents) filter (where p.status = 'success'), 0) / 100.0 as amount
        from raw.orders as o left join raw.payments as p on o.id = p.order_id group by o.id
      )
      select * from truth as t left join main_marts.fct_orders as f on t.id = f.order_id
      where t.amount is distinct from f.amount
```

Each CSV file is a table named `raw.<file name>`. Then run it, read the result, and approve it:

```bash
uv run factory run DATA-102
uv run factory review DATA-102
uv run factory approve DATA-102 --by YOUR_NAME
```

An approved change is merged into your current local branch. **Nothing is pushed.** That stays up to you.

### Start from a Jira issue

Copy the issue's text, with its key on the first line, into a file. Or paste it when the command asks.

```bash
uv run factory from-jira issue.txt
```

An agent reads your project and drafts `factory/tickets/DATA-104.yml`, including the SQL checks. The top of the file lists what Jira leaves open, and what each check does on today's data. **It is always a draft.** Answer the questions, read the SQL, then set `status: ready`.

Each question is at the end of the file, with possible answers and what each one changes:

```yaml
questions:
- question: Do gift cards count as payments?
  answers:
  - answer: 'Yes'
    changes: 'Nothing: the checks already count them'
  - answer: 'No'
    changes: Orders paid by gift card go down, and the first check must leave them out
  answer: ''                  # you write this, in your own words if none of them fits
```

A ticket with an unanswered question does not run. Your answers go to every agent. The checks follow the first possible answer, so change the SQL if you choose another.

If the key is not on the first line, add `--id DATA-104`. The text you paste is sent to Claude. This does not connect to Jira.

## Incidents

`watch` runs your models and tests on new raw data and writes a draft ticket for each failure:

```bash
uv run factory watch --raw raw_data_incident
```

```yaml
id: INC-ACCEPTED-VALUES-STG-PAYMENTS-PAYMENT-METHOD
title: accepted_values stg_payments payment_method fails on new data
type: incident
status: draft
problem: 'The dbt check `accepted_values stg_payments payment_method` fails on new raw data. ...'
fixes: accepted_values stg_payments payment_method   # the failing check
raw_data: raw_data_incident                          # the data it failed on
decision: ''                                         # you write this
may_change: []
done_when: []
```

- **If the data is wrong**, fix it at its source and delete the ticket.
- **If the models are wrong**, write the right behaviour under `decision`, such as "Pix is a real payment method. Treat it like the others." List the models whose data may change, set `status: ready`, and run it like any other ticket.

The failing check is the proof, so `done_when` is optional here. The factory works on the data that failed. The check must pass there without being removed, nothing else may get worse, and your usual raw data must still build. Keep the folder in `raw_data` until the ticket is done.

## Commands

Put `uv run` before each one.

| Command | What it does |
|---|---|
| `factory init` | Adds the factory's files to a dbt project |
| `factory from-jira FILE` | Turns the text of a Jira issue into a draft ticket |
| `factory run TICKET` | Works on a ticket, and ships it if it is low risk |
| `factory run TICKET --no-ship` | The same, but never ships by itself |
| `factory review TICKET` | Shows what an approver needs to know |
| `factory approve TICKET --by NAME` | Approves a waiting change and ships it |
| `factory ship TICKET` | Ships a low-risk change that `--no-ship` held back |
| `factory run TICKET --decision TEXT` | Runs it again with your answer to what stopped it |
| `factory airflow-dag` | Prints a DAG that [runs tickets in Airflow](#run-it-in-airflow) |
| `factory watch --raw FOLDER` | Tests new raw data, and writes a draft [incident ticket](#incidents) for each failure |
| `factory load-raw` | Copies the raw CSV files to the warehouse, once (not for DuckDB) |
| `factory ask "QUESTION"` | Turns a question into SQL and shows what it would read. Runs nothing by itself |
| `factory query "SQL"` | Runs one read-only SELECT on the raw tables and the shipped models |
| `factory tables` | Lists those tables and their columns |
| `factory sample` | Copies a small, masked part of the raw tables, for runs to build on (Postgres) |
| `factory check` | Tests the warehouse connection and builds the project once, without Claude |
| `factory status` | Lists every run with its result and cost |

`run --max-usd 5` caps what a whole ticket may cost, and `run --resume FOLDER` keeps paid answers in a folder so that a second try does not pay for them again.

`run --record` saves the agents' answers, and `replay TICKET` runs them again without calling Claude.

A run ends in one of these states:

| State | Meaning | What to do |
|---|---|---|
| `shipped` | Merged into your local branch | Push it when you are happy |
| `ready` | Passed and low risk, but held by `--no-ship` | `factory ship TICKET` |
| `awaiting_approval` | Passed, but something risky changed | Review it, then approve it or leave it |
| `needs_human` | The ticket breaks a rule, is unclear, or proves nothing | Fix the ticket and run it again |
| `blocked` | Still failing after the last round | Read the review, then fix the ticket or the rules |
| `error` | Something outside the ticket stopped it, such as a timeout | Read the message and run it again |

### Read a run from another program

Each run is in `.factory/runs/<TICKET>/run.json`, which is always complete JSON, also while the run goes on. These fields say what is happening and what changed:

| Field | What it holds |
|---|---|
| `status` | `running`, or one of the states above |
| `started_at`, `finished_at` | Times in UTC |
| `step` | Only while running: `name` is `prepare`, `plan`, `build`, `test` (the checks) or `verify` (the independent test), with its `started_at`, the `round`, and which `check` |
| `rounds` | What the builder said in each round, and each check's result |
| `diff` | Existing models whose data changes, once the checks pass: row counts, columns, and the fields below |
| `new_models` | Models that did not exist before, with the same fields as `diff` |
| `[].totals` | The sum of each number column, before and after |
| `[].key`, `[].rows` | Up to five changed rows, before and after. Only for models with a column that dbt tests as `unique`, and never for staging |
| `[].hidden_columns` | Columns left out of `totals` and `rows`, because their name or values look like personal data |

The rows are real values from your data. They are only in this file, not on the review page. The same rules as the personal data check decide what is left out, so a renamed phone or name column can still get through.

## How it works

```
ticket -> plan -> build -> checks -> independent test -> risk -> ship -> watch
(person)            ^        |              |              |               |
                    +--------+--------------+              |               |
                      failures, 3 rounds at most           |               |
                                       risky: a person approves            |
ticket <-------------------------------------------------------------------+
```

1. **Ticket.** The factory runs your `done_when` queries before any work starts. If none of them fails, the ticket proves nothing and goes back to you. An incident ticket is proved by its failing dbt check instead.
2. **Plan.** An agent that can only read says what will change, and lists what it took for granted.
3. **Build.** A new agent edits files in a separate git worktree. It has no shell.
4. **Checks.** These run in order, and the first failure goes back to the builder:
   allowed files and SQL, lint, `dbt build`, test coverage, personal data outside staging, your `done_when` queries, and a before and after comparison of every existing model.
5. **Independent test.** Another agent sees the change, but not the builder's explanation, and writes queries to break it. The factory runs them. Only returned rows count as a problem.
6. **Risk.** The factory decides from what changed, not from what an agent says. Changed data, a removed column or model, a changed test, or a large diff needs a person. An approval covers one exact commit.
7. **Ship and watch.** The change is merged and the factory's own production file is rebuilt. `watch` turns failing tests on new data into draft tickets.

The factory keeps its work in `.factory/`, which git ignores.

## Cost

In our runs of the example project, a ticket cost between $0.04 and $0.67. One ticket uses several agent sessions, and `session_budget_usd` in `factory/policy.yml` caps each session at $1.50 by default. Set `FACTORY_MODEL` to choose the Claude model.

## Ask questions about the data

```bash
uv run factory ask "How much did each region pay last month?"
uv run factory query "select region, count(*) from main_staging.stg_customers group by region"
```

`ask` gives Claude your question and the names, types and dbt descriptions of the tables. It gets no rows and no tools. The database checks the SQL without running it, and you see the SQL, how the question was read, and on Postgres how large the tables are. In a terminal it then asks whether to run it.

`query` returns at most 1,000 rows and stops after 30 seconds; change that with `--rows` and `--seconds`. Athena has no time limit per query, so set a limit on data scanned in its workgroup. Results stay on your computer, and they are not masked.

- `--local` uses a model on your computer instead of Claude. Set `FACTORY_LOCAL_MODEL` to its name. The address is Ollama's by default, and `FACTORY_LOCAL_URL` changes it for LM Studio or llama.cpp.
- `--sample` looks at the [sample](#work-on-a-sample) instead.
- `--json` is for other programs. An error is `{"error": "..."}` with exit code 1. Numbers with decimals and dates come as text.
- On Postgres, `query_user` under `engine` names a separate role for `query`. It needs to read the raw schemas and the production schemas.

## Use Postgres

Experimental. Run `uv add 'dbt-factory[postgres]'`, then:

1. Give the factory its own role. It reads your raw schemas and creates its own schemas, and nothing else:

   ```sql
   create role dbt_factory login password '...';
   grant create on database shop to dbt_factory;
   grant usage on schema raw_shop to dbt_factory;
   grant select on all tables in schema raw_shop to dbt_factory;
   ```

2. Add the `engine` block to `factory/policy.yml`. The template shows every setting. The schemas under `sources` must be the ones your dbt sources point to.
3. Put the password in `FACTORY_DB_PASSWORD` or in `~/.pgpass`, never in the project, and set `dialect = postgres` in `.sqlfluff`.
4. Run `uv run factory check`. It signs in, counts the raw tables, builds the project once in schemas of its own and removes them.

Everything else works as with Athena below: each build has its own schemas, and shipping builds `<schema_prefix>__<project>__prod_*`.

Postgres has no sandbox like DuckDB's either, so there are three fences. The factory reads the compiled SQL first and refuses tables outside the build, and functions that reach files, other servers or tables named in a text. Its own queries are read-only, and the server stops any query after `dbt_timeout_seconds`. The role is the fence that matters most: the factory refuses one that can read the whole server, and SQL that slips past the first check can still only read what the role can.

- If your project has its own `generate_schema_name`, let it use the default names when `target.name` is `factory`. Otherwise the factory stops before it writes anything.
- dbt compares unit test rows on Postgres as text, so `25.5` and `25.50` differ. The builder is told so. Recorded or hand-written unit tests may need quotes: `amount: '25.50'`.

### Work on a sample

With large raw tables, add `sample` to the `engine` block and run `uv run factory sample`. It copies some rows into a schema of the factory's own, `<schema_prefix>__<project>__sample__raw`. Your dbt project does not change.

- **Rows that belong together.** The factory starts at one main table, takes `rows` of its rows and everything that belongs to them, then adds what those rows refer to. It learns the links from foreign keys and `relationships` tests. It prints the links it found, and you can add others under `links`.
- **Personal data is masked in the database.** Columns are found by the names and values in `personal_data`. A value always gets the same mask within one sample, so joins hold. A name in a column called `notes` is not recognised, so list such columns under `mask`.
- **Every round builds on the sample.** When all checks pass, the changed models and everything that depends on them are built once on all raw data, with the models they need. The checks run again there, and the review shows both results.
- **Some runs use all data from the start:** incidents, and tickets whose checks already pass on the sample.

Models must read raw tables through `source()`. Run `factory sample` again when raw tables change; a run stops if their columns no longer match. `watch`, `check` and shipping always use all data.

## Use BigQuery

Experimental, and **not yet tried on Google's own service**. The tests use an open source stand-in, [bigquery-emulator](https://github.com/goccy/bigquery-emulator). It shows that the SQL runs, not that sign-in, rights, cost limits and time limits work. Start with a project that holds nothing important, and please report what you find.

Run `uv add 'dbt-factory[bigquery]'`, then:

1. Give the factory its own service account, with these roles and no others:
   - BigQuery Data Viewer on each raw dataset
   - BigQuery Job User on the project
   - a custom role on the project with only `bigquery.datasets.create`. The account becomes owner of the datasets it creates
2. Add the `engine` block to `factory/policy.yml`. The template shows every setting. Raw datasets must be in the same Google Cloud project and location.
3. Sign in with `gcloud auth application-default login` and name the service account in `impersonate_service_account`, for which you need the Service Account Token Creator role on it. Or point `GOOGLE_APPLICATION_CREDENTIALS` to a key file outside the project. Set `dialect = bigquery` in `.sqlfluff`.
4. Run `uv run factory check`. It signs in, looks for the raw tables, builds the project once in datasets of its own and removes them.

Tickets still say `raw.orders` and `main_marts.fct_orders`. Each build has its own datasets, and shipping builds `<schema_prefix>__<project>__prod_*`.

- **Cost.** BigQuery bills for the data that a query reads. `max_gb_per_query` (100 if you leave it out) stops a larger one before it starts, in dbt too. It is a limit for one query, not for a run, so also set a daily quota on the project.
- **Fences.** The factory reads the compiled SQL first and refuses tables outside the build, `INFORMATION_SCHEMA`, external queries and AI functions. Then it asks BigQuery for a dry run of its own queries, and refuses them if they are not a plain read or if BigQuery names a table outside the build. The service account is the fence that matters most.
- `amount / 100` is a float in BigQuery. For money, use `numeric '100'` or cast the result to `numeric`.
- `factory sample` works only with Postgres so far. Every round reads the full raw tables.
- `uv run factory load-raw` copies the sample CSV files to the raw dataset. For that, the account must also be allowed to write there.

## Use Snowflake

Experimental, and **not yet tried on Snowflake's own service**. The tests use an open source stand-in, [fakesnow](https://github.com/tekumara/fakesnow). It shows that the SQL runs, not that sign-in, roles, cost and time limits work. Start with a database that holds nothing important, and please report what you find.

Run `uv add 'dbt-factory[snowflake]'`, then:

1. Give the factory its own role, user and small warehouse:

   ```sql
   create role dbt_factory;
   create warehouse dbt_factory warehouse_size = xsmall auto_suspend = 60 initially_suspended = true;
   grant usage on warehouse dbt_factory to role dbt_factory;
   grant usage, create schema on database shop to role dbt_factory;
   grant usage on schema shop.raw_shop to role dbt_factory;
   grant select on all tables in schema shop.raw_shop to role dbt_factory;
   create user dbt_factory type = service default_role = dbt_factory default_secondary_roles = ()
     rsa_public_key = '...' statement_timeout_in_seconds = 600;
   grant role dbt_factory to user dbt_factory;
   ```

2. Add the `engine` block to `factory/policy.yml`. The template shows every setting. The schemas under `sources` must be the ones your dbt sources point to, in the same database.
3. Set `private_key_path` to a key outside the project, with its passphrase in `FACTORY_DB_KEY_PASSPHRASE`. A password or access token goes in `FACTORY_DB_PASSWORD`. Set `dialect = snowflake` in `.sqlfluff`.
4. Run `uv run factory check`. It signs in, looks for the raw tables, builds the project once in schemas of its own and removes them.

Tickets still say `raw.orders` and `main_marts.fct_orders`, in small letters. Each build has its own schemas, and shipping builds `<schema_prefix>__<project>__prod_*`.

- **Cost.** Snowflake bills the time that the warehouse is awake. The factory cannot limit that, so give the warehouse a resource monitor. `factory ask` shows how much data a query would read, not its price.
- **Time.** The factory's own queries stop after `dbt_timeout_seconds`. dbt has no such setting for Snowflake, so `statement_timeout_in_seconds` on the user stops the queries of dbt.
- **Fences.** The factory reads the compiled SQL first and refuses tables outside the build, stages, `identifier()`, account views and AI functions. The role is the fence that matters most. The factory refuses roles such as `SYSADMIN`, and a user that works with all its roles at once (`default_secondary_roles`).
- `factory sample` works only with Postgres so far. Every round reads the full raw tables.

## Use Amazon Athena

Experimental. Run `uv add 'dbt-factory[athena]'`, then:

1. Add the `engine` block to `factory/policy.yml`. The template shows every setting.
2. Point your dbt sources at the `raw_schema` you chose, and set `dialect = athena` in `.sqlfluff`.
3. Run `uv run factory load-raw` to copy the sample CSV files, or use a schema that already has tables.

Tickets still say `raw.orders` and `main_marts.fct_orders`, in Athena SQL. Each build gets its own schemas, named after `schema_prefix`, and they are removed when the run ends. `from-jira` builds the project once to try the checks, and removes its schemas too. `watch` reads the raw schema as it is now, so `--raw` and a ticket's own `raw_data` folder only work with DuckDB. Shipping builds `<schema_prefix>__<project>__prod_*`.

Athena has no sandbox like DuckDB's. The factory reads the compiled SQL and refuses tables outside the build before it runs anything, but dbt still uses your AWS credentials. Use a profile that can only reach the factory's schemas and folder, and a workgroup with a limit on data scanned.

## Run it in Airflow

You start a run with a ticket id, and a passed ticket becomes a pull request. **Nothing is merged and production is not built.** Merging the pull request is the approval, and your usual deployment takes it from there.

```
check -> work -> open_pull_request
              -> ask -> answer -> run_again     (when the ticket needs a person)
```

It needs Airflow 2.8 or newer with Python 3.9 or newer, on any host whose workers can run your own programs. On Airflow 3 it needs 3.1. The tests run on 2.8.4, 2.11.2, 3.1.8 and 3.4.1.

1. **On the workers**, install git, [Claude Code](https://code.claude.com/docs/en/setup), and dbt-factory in an environment of its own, so that dbt and Airflow cannot upset each other's packages:

   ```bash
   uv venv /opt/dbt-factory && uv pip install --python /opt/dbt-factory/bin/python dbt-factory
   ```

   For a warehouse, add its extra, such as `'dbt-factory[postgres]'`.
2. **Add two Airflow connections** of type Generic, each with only a password. They can live in your secrets backend.

   | Connection | Password |
   |---|---|
   | `factory_github` | A fine-grained GitHub token for this one repository, with read and write access to Contents and Pull requests |
   | `factory_claude` | An Anthropic API key, or a token from `claude setup-token`, which uses your Claude plan and lasts a year |

3. **Add the DAG** to your DAGs folder with `uv run factory airflow-dag > dags/dbt_factory_dag.py`. At the bottom of the file, write one line for each dbt project:

   ```python
   factory_dag("shop_factory", repo="me/shop", project_dir="analytics", answers="s3://aws_default@my-bucket/factory-answers")
   ```

   `answers` is where paid answers are kept. The default is a folder on the worker, which is only right if you have one worker. The other settings are described in the file.
4. **Trigger it** with a ticket that is committed to `main` and `ready`. Tick `replay` to try it for free, if the project has recorded answers for that ticket.

What to expect:

- **One worker does the whole ticket**, in a fresh clone that is deleted afterwards. Only the pushed branch goes on to the next task.
- **Retries do not pay twice.** Each answer from Claude is saved as soon as it is in, and used again if the files are still the same. The session that was cut off is asked again.
- **Cost** is capped at `max_usd` for one run, $5 by default, over all its tries. A session that was cut off counts for its full cap.
- **A question on Airflow 2** ends the run as failed, so that you notice it. The log of the `ask` task has the question and a link to the trigger form, already filled in. Write your answer under `decision` and start the run.
- **A question on Airflow 3** waits under Required Actions for up to seven days without holding a worker. Your answer starts a new run by itself. On Airflow 3.1 the form also shows the DAG's own fields; leave them as they are. Airflow 3.1 and 3.2 need the triggerer running for this.
- **A run with your answer** has its own budget, on both.
- **One ticket at a time** for each DAG, unless you raise `at_once`. A ticket that already has an open pull request is refused before it costs anything.
- **On a warehouse**, each run has its own schemas, so a run of the same ticket on your laptop cannot remove its tables. The factory signs in with what the worker has: set `FACTORY_DB_PASSWORD` and the like in the workers' environment, not in the DAG file. On Athena, if the policy names an `aws_profile` that the workers do not have, add `env={"FACTORY_AWS_PROFILE": ""}` to use the worker's own AWS role. A worker that is killed outright on its last try leaves its schemas behind.

The GitHub token and Airflow's own settings are never passed to the factory, so neither Claude nor dbt can see them. This is still not a container: use a separate worker queue or the Kubernetes executor if you need more.

## Before you use it on real data

- **What Claude sees.** Agents can read every file committed in the project, including raw CSV files. Do not commit data you may not send to Claude.
- **Isolation.** Agents have no shell, dbt runs without your credentials, and DuckDB cannot open other files or the network. This is not a container, so use one if you need stronger isolation.
- **Approval.** `--by` is only a name typed on the command line. Use pull request reviews for approvals that must be proven.
- **Personal data.** The check looks for telling column names and email-like values. It will miss a renamed phone or name column.
- **Size.** Whole tables are compared in memory, so very large tables will not fit.
- **Seeds** are not tested yet.

## Work on dbt-factory

```bash
git clone https://github.com/teoria/dbt-factory
cd dbt-factory
uv run pytest -n 4 tests
```

The Airflow tests start a real Airflow, so they need one in an environment of its own:

```bash
uv venv .venv-airflow --python 3.12
uv pip install --python .venv-airflow/bin/python pytest apache-airflow==3.4.1 \
  -c https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt
.venv-airflow/bin/python -m pytest tests/airflow
```

For Airflow 2, also install `psycopg2-binary` and point `AIRFLOW_TEST_DB` at an empty Postgres database, as in `.github/workflows/test.yml`.

The tests run the real factory on `tests/project`, with recorded answers standing in for Claude, so they are free. Many of them play a careless or hostile agent and check that it gets stopped. The checks are in `src/dbt_factory/gates.py`, and the prompts are in `src/dbt_factory/agent.py`.

To use code that is not released yet, run `uv add git+https://github.com/teoria/dbt-factory`.

### Release a version

1. Run `uv version --bump patch` (or `minor`), then commit and merge the change.
2. On the updated `main`, tag it with that version: `git tag v0.2.1 && git push origin v0.2.1`.

The tag starts `.github/workflows/release.yml`, which runs the tests, checks that the tag matches the version, and publishes to PyPI. PyPI never accepts the same version twice.

## License

[MIT](https://github.com/teoria/dbt-factory/blob/main/LICENSE). This project is not affiliated with dbt Labs or Anthropic.
