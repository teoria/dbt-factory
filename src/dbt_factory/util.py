"""The dbt project being worked on, git, and the isolated dbt runner."""
import json
import os
import subprocess
import sys
from functools import cache
from pathlib import Path
from types import SimpleNamespace

import yaml

BOT = ["-c", "user.name=dbt-factory", "-c", "user.email=dbt-factory@localhost"]
SOURCES = {"model-paths": "models", "seed-paths": "seeds", "test-paths": "tests", "macro-paths": "macros",
           "snapshot-paths": "snapshots", "analysis-paths": "analyses"}


DBT_TIMEOUT = 600  # seconds, unless the policy says otherwise


class Stop(Exception):
    """An expected reason to stop, shown to the person without a traceback."""


class OverBudget(Stop):
    """The money for this ticket is spent. Trying again would not help."""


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


def dbt(command, folder: Path, out: Path, *options):
    """Run dbt on the tables that belong to this folder."""
    from .engines import engine
    if command == "build" and engine().guards:
        # Look before the first write: a project can choose its own schema names, and those may be real ones.
        ok, log = dbt("parse", folder, out)
        if not ok:
            return ok, log
        if problems := engine().misplaced(out, manifest(out)):
            raise Stop("Nothing was built, because dbt would write outside the factory's schemas. If the project has its own "
                       "generate_schema_name, let it start names with target.schema when target.name is 'factory'.\n"
                       + "\n".join(problems[:10]))
    out.mkdir(parents=True, exist_ok=True)
    (out / "profiles.yml").write_text(
        yaml.safe_dump({project().profile: {"target": "factory", "outputs": {"factory": engine().profile(out)}}}))
    db = engine()
    start = [str(Path(sys.executable).parent / "dbt"), "--no-use-colors"]
    if db.sampled:
        start = [sys.executable, "-P", "-m", "dbt_factory.on_sample",
                 json.dumps({real: db.sample_schemas[name] for name, real in db.real_sources.items()})]
    limit = policy().get("dbt_timeout_seconds", DBT_TIMEOUT)
    try:
        p = subprocess.run(
            [*start, command,
             "--project-dir", str(folder), "--profiles-dir", str(out),
             "--target-path", str(out / "target"), "--log-path", str(out / "logs"), *options],
            env=clean_env() | engine().env(), capture_output=True, text=True, timeout=limit)
    except subprocess.TimeoutExpired:
        raise Stop(f"dbt {command} took longer than {limit} seconds and was stopped. "
                   "Raise dbt_timeout_seconds in factory/policy.yml if it needs more.")
    if command == "build":
        done = {r["unique_id"]: r["status"] for r in dbt_results(out) or []}
        (out / "built.json").write_text(json.dumps(done))
    return p.returncode == 0, p.stdout + p.stderr


def built(out: Path):
    """How each node ended in the last build in this folder."""
    f = out / "built.json"
    return json.loads(f.read_text()) if f.exists() else {}


def manifest(out: Path):
    return json.loads((out / "target/manifest.json").read_text())


def dbt_results(out: Path):
    """What each node did in the last dbt command, or None if dbt could not start."""
    f = out / "target/run_results.json"
    return json.loads(f.read_text())["results"] if f.exists() else None
