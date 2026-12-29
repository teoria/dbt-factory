"""Paths, git, and the isolated dbt runner."""
import json
import os
import subprocess
import sys
from pathlib import Path

import duckdb
import yaml

ROOT = Path(os.environ.get("FACTORY_ROOT", Path(__file__).resolve().parent.parent))
STATE = ROOT / ".factory"
BOT = ["-c", "user.name=dbt-factory", "-c", "user.email=dbt-factory@localhost"]


class Stop(Exception):
    """An expected reason to stop, shown to the person without a traceback."""


def git(*args, cwd=None, check=True, stdin=None):
    p = subprocess.run(["git", *args], cwd=cwd or ROOT, input=stdin, capture_output=True, text=True)
    if check and p.returncode:
        raise Stop(f"git {args[0]} failed: {p.stderr.strip()}")
    return p.stdout.rstrip("\n")


def policy():
    return yaml.safe_load((ROOT / "policy.yml").read_text())


def clean_env():
    """What agent-written code gets to see: no tokens, no cloud credentials."""
    return {k: os.environ[k] for k in ("PATH", "HOME", "LANG", "TMPDIR") if k in os.environ}


def load_raw(db: Path, raw_dir: Path):
    """Create a fresh warehouse file holding only the raw tables."""
    db.parent.mkdir(parents=True, exist_ok=True)
    db.unlink(missing_ok=True)
    with duckdb.connect(str(db)) as con:
        con.execute("create schema raw")
        for f in sorted(raw_dir.glob("*.csv")):
            con.execute(f"create table raw.{f.stem} as from read_csv(?)", [str(f)])


def dbt(command, project: Path, out: Path):
    """Run dbt against out/warehouse.duckdb. DuckDB itself may not touch files or the network."""
    out.mkdir(parents=True, exist_ok=True)
    profile = {"type": "duckdb", "path": str(out / "warehouse.duckdb"), "schema": "main", "threads": 1,
               "config_options": {"enable_external_access": False}}
    (out / "profiles.yml").write_text(
        yaml.safe_dump({"shop": {"target": "factory", "outputs": {"factory": profile}}}))
    p = subprocess.run(
        [str(Path(sys.executable).parent / "dbt"), "--no-use-colors", command,
         "--project-dir", str(project), "--profiles-dir", str(out),
         "--target-path", str(out / "target"), "--log-path", str(out / "logs")],
        env=clean_env(), capture_output=True, text=True, timeout=600)
    return p.returncode == 0, p.stdout + p.stderr


def manifest(out: Path):
    return json.loads((out / "target/manifest.json").read_text())


def query(db: Path, sql, limit=None):
    with duckdb.connect(str(db), read_only=True, config={"enable_external_access": False}) as con:
        cur = con.execute(sql)
        rows = cur.fetchmany(limit) if limit else cur.fetchall()
        return [d[0] for d in cur.description], rows
