"""The dbt project being worked on, git, and the isolated dbt runner."""
import json
import os
import subprocess
import sys
from functools import cache
from pathlib import Path
from types import SimpleNamespace

import duckdb
import yaml

BOT = ["-c", "user.name=dbt-factory", "-c", "user.email=dbt-factory@localhost"]
SOURCES = {"model-paths": "models", "seed-paths": "seeds", "test-paths": "tests", "macro-paths": "macros",
           "snapshot-paths": "snapshots", "analysis-paths": "analyses"}


DBT_TIMEOUT = 600  # seconds


class Stop(Exception):
    """An expected reason to stop, shown to the person without a traceback."""


@cache
def project():
    """The dbt project the command was run from. It may be a whole repository or a folder in one."""
    here = Path.cwd().resolve()
    root = next((d for d in (here, *here.parents) if (d / "dbt_project.yml").exists()), None)
    if not root:
        raise Stop("There is no dbt_project.yml here. Run this from your dbt project.")
    top = subprocess.run(["git", "rev-parse", "--show-toplevel"], cwd=root, capture_output=True, text=True).stdout.strip()
    if not top:
        raise Stop("The factory works through git. Run `git init` here and commit the dbt project first.")
    config = yaml.safe_load((root / "dbt_project.yml").read_text())
    paths = [p for key, default in SOURCES.items() for p in config.get(key, [default])]
    return SimpleNamespace(
        root=root, name=config["name"], profile=config["profile"], state=root / ".factory",
        prefix=root.relative_to(Path(top).resolve()).as_posix().removeprefix("."),
        sources=[p for p in (*paths, "dbt_project.yml", ".sqlfluff", "packages.yml", "dependencies.yml") if (root / p).exists()],
        packages=config.get("packages-install-path", "dbt_packages"),
        has_packages=any((root / f).exists() for f in ("packages.yml", "dependencies.yml")))


def git(*args, cwd=None, check=True, stdin=None):
    p = subprocess.run(["git", *args], cwd=cwd or project().root, input=stdin, capture_output=True, text=True)
    if check and p.returncode:
        raise Stop(f"git {args[0]} failed: {p.stderr.strip()}")
    return p.stdout.rstrip("\n")


def settings(name):
    """A file from the project's factory/ folder."""
    f = project().root / "factory" / name
    if not f.exists():
        raise Stop(f"factory/{name} is missing. Run `uv run factory init` first.")
    return f.read_text()


def policy():
    return yaml.safe_load(settings("policy.yml"))


def state_dir():
    d = project().state
    d.mkdir(exist_ok=True)
    (d / ".gitignore").write_text("*\n")
    return d


def clean_env():
    """What agent-written code gets to see: no tokens, no cloud credentials."""
    return {k: os.environ[k] for k in ("PATH", "HOME", "LANG", "TMPDIR") if k in os.environ}


def load_raw(db: Path, raw_dir: Path):
    """Create a fresh warehouse file holding only the raw tables."""
    files = sorted(raw_dir.glob("*.csv"))
    if not files:
        raise Stop(f"There are no CSV files in {raw_dir}. Check raw_data in factory/policy.yml, or in the ticket.")
    db.parent.mkdir(parents=True, exist_ok=True)
    db.unlink(missing_ok=True)
    with duckdb.connect(str(db)) as con:
        con.execute("create schema raw")
        for f in files:
            con.execute(f'create table raw."{f.stem}" as from read_csv(?)', [str(f)])


def dbt(command, folder: Path, out: Path, *options):
    """Run dbt against out/warehouse.duckdb. DuckDB itself may not touch files or the network."""
    out.mkdir(parents=True, exist_ok=True)
    profile = {"type": "duckdb", "path": str(out / "warehouse.duckdb"), "schema": "main", "threads": 1,
               "config_options": {"enable_external_access": False}}
    (out / "profiles.yml").write_text(
        yaml.safe_dump({project().profile: {"target": "factory", "outputs": {"factory": profile}}}))
    try:
        p = subprocess.run(
            [str(Path(sys.executable).parent / "dbt"), "--no-use-colors", command,
             "--project-dir", str(folder), "--profiles-dir", str(out),
             "--target-path", str(out / "target"), "--log-path", str(out / "logs"), *options],
            env=clean_env(), capture_output=True, text=True, timeout=DBT_TIMEOUT)
    except subprocess.TimeoutExpired:
        raise Stop(f"dbt {command} took longer than {DBT_TIMEOUT} seconds and was stopped.")
    return p.returncode == 0, p.stdout + p.stderr


def manifest(out: Path):
    return json.loads((out / "target/manifest.json").read_text())


def dbt_results(out: Path):
    """What each node did in the last dbt command, or None if dbt could not start."""
    f = out / "target/run_results.json"
    return json.loads(f.read_text())["results"] if f.exists() else None


def query(db: Path, sql, limit=None):
    with duckdb.connect(str(db), read_only=True, config={"enable_external_access": False}) as con:
        cur = con.execute(sql)
        rows = cur.fetchmany(limit) if limit else cur.fetchall()
        return [d[0] for d in cur.description], rows
