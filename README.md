# dbt task factory

A small, working ASDLC factory for data work. A ticket goes in. Agents plan, build and test the dbt change, a plain Python program checks everything they do, and a person approves whatever is risky. It runs on your machine with sample shop data in DuckDB.

## Try it

You need [uv](https://docs.astral.sh/uv/) and git. uv installs Python 3.13 if you don't have it, and the exact package versions in `uv.lock`.

```bash
uv run factory demo
uv run factory review DATA-102
uv run factory approve DATA-102 --by YOUR_NAME
uv run factory watch --raw raw_data_incident
uv run factory status
```

The first command also installs everything. If you downloaded a zip instead of cloning, run `./factory.sh setup` once before it, because the factory needs its own git repository.

`uv run factory demo` and `uv run factory replay DATA-101` re-apply recorded Claude sessions. They are free, and the checks still run for real. `uv run factory run DATA-101` uses Claude Code live, which must be installed and signed in. The recorded runs cost $0.43, $0.30 and $0.04.

`uv run factory --help` lists every command. The same ones exist as `make` targets, such as `make approve T=DATA-102 BY=YOUR_NAME`. Run `make` to list them.

| Ticket | What it asks for | What happens |
|---|---|---|
| DATA-101 | A new customer summary | The first try fails the linter and goes back. The second passes and ships by itself, because it only adds things |
| DATA-102 | Fix revenue that counts failed payments | Passes, then waits for a person, because existing numbers change |
| DATA-103 | A mart with customer emails | Stops at the plan, because personal data may not leave staging |
| `watch` | New data arrives with an unknown payment method | A dbt test fails and becomes a draft ticket for a person to complete |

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
7. **Ship and watch.** The change merges into local `main` and the production warehouse file is rebuilt. `watch` turns failing tests on new data into draft tickets.

Each run leaves a one-page summary for the reviewer in `.factory/runs/TICKET/review.md`.

## Where to change things

| File | Holds |
|---|---|
| `policy.yml` | Allowed files, forbidden SQL, personal data rules, what needs approval, limits on rounds and cost |
| `AGENT_RULES.md` | How your team writes dbt |
| `tickets/` | One file per task. Copy `DATA-101.yml` to write your own |
| `factory/gates.py` | The checks. Add one by writing a function and listing it in `GATES` |
| `factory/agent.py` | The prompts and how Claude is started |
| `dbt_project/` | The sample project |
| `pyproject.toml` | Python dependencies. Change them with `uv add` and `uv remove`, then commit `uv.lock` too |

Run the tests with `uv run pytest -n 4 tests` or `make test`. Most of them play a careless or hostile agent and check that it gets stopped.

## Before you use it on real data

- **Isolation.** Agents have no shell, dbt runs without your credentials, and DuckDB cannot open files or the network. That is enough for this sample. With a real warehouse, use a container and a role that can only write to a development schema.
- **Approval.** `--by` is just a name typed on the command line. Use pull request reviews for real approvals.
- **Comparison.** Whole tables are compared in memory. On large tables, compare in the warehouse by key.
- **Personal data.** The check looks for telling column names and email-like values. It will miss a renamed phone or name column.
- **Merging.** Low-risk changes merge without a person. Use `uv run factory run TICKET --no-ship` to stop that.
