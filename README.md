# dbt-factory

An ASDLC factory you install in a dbt project. You write a ticket. Agents plan, build and test the dbt change, a plain Python program checks everything they do, and a person approves whatever is risky.

[dbt-factory-example](https://github.com/teoria/dbt-factory-example) is a small dbt project that uses it.

## Install it in a dbt project

You need [uv](https://docs.astral.sh/uv/), git, and [Claude Code](https://code.claude.com/docs/en/setup) signed in. The dbt project must be committed to git. It can be the whole repository or a folder in one.

```bash
uv add dbt-factory
uv run factory init
```

For the newest code that is not released yet, use `uv add git+https://github.com/teoria/dbt-factory`.

If the project has no `pyproject.toml` yet, run `uv init --bare` first. `init` adds these files and never overwrites one you have:

| File | Holds |
|---|---|
| `factory/policy.yml` | Allowed files, forbidden SQL, personal data rules, what needs approval, limits on rounds and cost |
| `factory/agent_rules.md` | How your team writes dbt |
| `factory/tickets/EXAMPLE-1.yml` | A ticket to copy |
| `.sqlfluff` | SQL style for the linter |

Read them, make them yours, and commit them. The factory keeps its own work in `.factory/`, which git ignores.

**It works with DuckDB for now.** The factory builds each change in a fresh DuckDB file, with raw data from a folder of CSV files. It does not connect to Athena, Snowflake, BigQuery or your existing dbt profile. Seeds are not tested yet.

## Use it

```bash
uv run factory run DATA-104
uv run factory review DATA-104
uv run factory approve DATA-104 --by YOUR_NAME
uv run factory watch --raw new_data
uv run factory status
```

`uv run factory --help` lists every command. `run --record` saves the Claude sessions, and `replay` runs them again for free.

## How it works

```
ticket -> plan -> build -> checks -> independent test -> risk -> ship -> watch
(person)            ^        |              |              |               |
                    +--------+--------------+              |               |
                      failures, 3 rounds at most           |               |
                                       risky: a person approves            |
ticket <-------------------------------------------------------------------+
```

1. **Ticket.** A person writes the problem and `done_when`: SQL that returns the rows that are wrong. The factory runs it before any work starts. If nothing fails yet, the ticket proves nothing and goes back.
2. **Plan.** A read-only session says what will change and lists what it took for granted.
3. **Build.** A new session edits files in a separate git worktree. It has no shell.
4. **Checks.** The program runs these in order, and the first failure goes back to Build: allowed files and SQL, lint, `dbt build`, test coverage, personal data in the built tables, the ticket's own SQL, and a before/after comparison of every existing model.
5. **Independent test.** Another session sees the change but not the builder's explanation, and writes queries to break it. The program runs them. Only returned rows count as a problem.
6. **Risk.** The program decides from what changed, not from what an agent says. Changed data, removed columns, changed tests or a large diff need a person. The approval covers one exact commit.
7. **Ship and watch.** The change merges into your local branch, and the factory's own production file, `.factory/prod/warehouse.duckdb`, is rebuilt. Nothing is pushed. `watch` turns failing tests on new data into draft tickets.

## Work on the factory itself

```bash
uv run pytest -n 4 tests
```

The tests run the real factory on `tests/project`, with recorded sessions standing in for Claude. Many of them play a careless or hostile agent and check that it gets stopped. The checks are in `src/dbt_factory/gates.py`, and the prompts are in `src/dbt_factory/agent.py`.

### Release a version

1. Run `uv version --bump patch` (or `minor`), then commit and merge the change.
2. On the updated `main`, tag it: `git tag v0.2.1 && git push origin v0.2.1`, with your version.

The tag starts `.github/workflows/release.yml`. It runs the tests, checks that the tag matches the version, and publishes to PyPI. PyPI never accepts the same version twice.

## Before you use it on real data

- **Isolation.** Agents have no shell, dbt runs without your credentials, and DuckDB cannot open files or the network. With a real warehouse, use a container and a role that can only write to a development schema.
- **Approval.** `--by` is just a name typed on the command line. Use pull request reviews for real approvals.
- **Comparison.** Whole tables are compared in memory. On large tables, compare in the warehouse by key.
- **Personal data.** The check looks for telling column names and email-like values. It will miss a renamed phone or name column.
- **Merging.** Low-risk changes merge without a person. Use `uv run factory run TICKET --no-ship` to stop that.

## License

[MIT](https://github.com/teoria/dbt-factory/blob/main/LICENSE). This project is not affiliated with dbt Labs or Anthropic.
