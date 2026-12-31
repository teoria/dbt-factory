#!/usr/bin/env python3
"""Stands in for the `claude` command: gives the recorded answers, one after the other, and keeps a log of what it saw."""
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

prompt, log = sys.stdin.read(), Path(os.environ["FACTORY_FAKE_LOG"])
shape = json.loads(sys.argv[sys.argv.index("--json-schema") + 1])["properties"]
step = "test" if "probes" in shape else "plan" if "goal" in shape else "build"
seen = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
crash = os.environ.get("FACTORY_FAKE_CRASH") == step and not any(s["crash"] for s in seen)
n = 1 + sum(s["step"] == step and not s["crash"] for s in seen)
with log.open("a") as f:
    f.write(json.dumps({"step": step, "crash": crash, "cap": sys.argv[sys.argv.index("--max-budget-usd") + 1],
                        "env": sorted(os.environ), "pid": os.getpid(), "decided": "What a person decided" in prompt}) + "\n")
if crash:
    os.kill(os.getppid(), signal.SIGKILL)  # the factory dies in the middle of a paid session
    sys.exit(1)
time.sleep(float(os.environ.get("FACTORY_FAKE_SLEEP", 0)))
ticket = re.search(r"^# Ticket (\S+):", prompt, re.M).group(1)
recording = Path(os.environ["FACTORY_FAKE_ANSWERS"]) / ticket / f"{step}-{n}.json"
if (patch := recording.with_suffix(".patch")).exists():
    prefix = subprocess.run(["git", "rev-parse", "--show-prefix"], capture_output=True, text=True, check=True).stdout.strip()
    subprocess.run(["git", "apply", "--whitespace=nowarn", f"--directory={prefix}", str(patch)], check=True)
print(json.dumps({"structured_output": json.loads(recording.read_text()), "total_cost_usd": 0.25}))
