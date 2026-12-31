"""Automated checks. Each returns (passed, detail). The first failure goes back to the agent."""
import math
import re
import subprocess
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from . import agent
from .engines import NO_TEXT, engine, using_sample
from .util import Stop, built, clean_env, dbt, dbt_results, manifest, project


class NeedsHuman(Exception):
    """The factory cannot judge this by itself."""


def query(out, sql, limit=None):
    return engine().query(out, sql, limit)


def matches(path, pattern):
    """`*` stays within a folder and `**/` spans any number of them."""
    parts = re.split(r"(\*\*/|\*)", pattern)
    return re.fullmatch("".join({"**/": "(?:.+/)?", "*": "[^/]*"}.get(p, re.escape(p)) for p in parts), path)


def scope(ctx):
    """Only allowed files, and nothing dangerous in them. Runs before any agent-written SQL does."""
    problems = [] if ctx.changed else ["No files were changed."]
    for path in ctx.changed:
        if not any(matches(path, g) for g in ctx.policy["allowed_paths"]):
            problems.append(f"{path}: outside the allowed paths")
            continue
        f = ctx.work / path
        if f.is_symlink():
            problems.append(f"{path}: symlinks are not allowed")
        elif f.exists():
            text = f.read_text()
            for pattern in ctx.policy["forbidden_anywhere"]:
                if m := re.search(pattern, text, re.I):
                    problems.append(f"{path}: `{m.group(0)}` is not allowed")
            # Comments and quoted text may contain words like "update", so they are skipped here.
            sql = re.sub(r"--[^\n]*|'[^'\n]*'", " ", text) if f.suffix == ".sql" else ""
            for pattern in ctx.policy["forbidden_sql"]:
                if m := re.search(pattern, sql, re.I):
                    problems.append(f"{path}: `{m.group(0)}` is not allowed")
    return not problems, "\n".join(problems) or f"{len(ctx.changed)} files, all in scope"


def lint(ctx):
    files = [f for f in ctx.changed if f.endswith(".sql") and (ctx.work / f).exists()]
    if not files:
        return True, "No SQL files to lint"
    p = subprocess.run([str(Path(sys.executable).parent / "sqlfluff"), "lint", "--nocolor", *files],
                       cwd=ctx.work, env=clean_env(), capture_output=True, text=True)
    return p.returncode == 0, "SQL style is clean" if p.returncode == 0 else (p.stdout + p.stderr)[-3000:]


BAD = ("fail", "error", "runtime error", "partial success", "skipped")


def check_name(unique_id, node):
    """A name that stays the same when a test's arguments change, unlike the one dbt gives it."""
    kind, _, *rest = unique_id.split(".")
    if kind == "unit_test":
        return " ".join(["unit_test", *rest])
    if meta := node.get("test_metadata"):
        source = re.search(r"source\('([^']+)', *'([^']+)'\)", str(meta["kwargs"].get("model")))
        owner = (node.get("attached_node") or "").split(".")[-1] or (source and ".".join(source.groups()))
        if owner:
            return " ".join(filter(None, [meta["name"], owner, node.get("column_name")]))
    return rest[0]


def run_all(folder, out, *select):
    """Build every model even if tests fail, then run every test. Returns results by check name, and dbt's log.

    `dbt build` skips whatever comes after a failing test, which would leave nothing to compare.
    """
    found, logs = {}, ""
    for command, *options in (("build", "--exclude-resource-type", "test", "--exclude-resource-type", "unit_test"), ("test",)):
        (out / "target/run_results.json").unlink(missing_ok=True)
        _, log = dbt(command, folder, out, *options, *select)
        results = dbt_results(out)
        if results is None:
            return None, log
        logs, nodes = logs + log, manifest(out)["nodes"]
        for r in results:
            name = check_name(r["unique_id"], nodes.get(r["unique_id"], {}))
            c = found.setdefault(name, {"count": 0, "bad": [], "rows": 0, "warned": False})
            c["count"] += 1
            c["warned"] |= r["status"] == "warn"
            if r["status"] in BAD:
                c["bad"] = sorted([*c["bad"], r["status"]])
                c["rows"] += r.get("failures") or 0
    return found, logs


def incident_build(ctx):
    """The ticket's check must pass. Others may only fail if they already did, and not by more."""
    after, log = run_all(ctx.work, ctx.new)
    if after is None:
        return False, log[-4000:]
    name, problems, still = ctx.ticket["fixes"], [], []
    if after.get(name, {"count": 0})["count"] < ctx.before[name]["count"]:
        problems.append(f"{name}: this check was removed. Fix the cause and keep the check.")
    for check, now in after.items():
        was = ctx.before.get(check, {"bad": [], "rows": 0})
        if check == name and now["warned"]:
            problems.append(f"{check}: only warns now. Fix the cause and keep the check as strict as it was.")
        if not now["bad"]:
            continue
        if check == name:
            problems.append(f"{check}: still fails on the new data")
        elif now["bad"] == was["bad"] and now["rows"] <= was["rows"]:
            still.append(check)
        else:
            problems.append(f"{check}: fails, and did not fail like this before the change")
    if problems:
        return False, "\n".join(problems) + "\n\n" + log[-4000:]
    return True, f"{name} now passes" + (f". Still failing, as before: {', '.join(still)}" if still else "")


def check_base(out):
    """The project as it is must fit the rules for SQL in a shared warehouse, or no change to it could pass."""
    if engine().guards and (problems := engine().unsafe(out, m := manifest(out), m)):
        raise Stop("The project has SQL that the factory cannot allow or check, before any change. A raw schema that is missing "
                   "goes under engine.sources in factory/policy.yml.\n" + "\n".join(problems[:10]))


def build(ctx):
    db = engine()
    if db.guards:
        ok, log = dbt("compile", ctx.work, ctx.new)
        if not ok:
            return False, log[-4000:]
        if problems := db.unsafe(ctx.new, manifest(ctx.new), manifest(ctx.base)):
            return False, "Nothing was built, because this is not allowed:\n" + "\n".join(problems)
    raw = db.raw_state(ctx.new)
    if ctx.before:
        ok, detail = incident_build(ctx)
    else:
        ok, log = dbt("build", ctx.work, ctx.new)
        detail = re.findall(r"Done\. .*", log)[-1] if ok else log[-4000:]
    if not ok:
        return False, detail
    if ctx.usual_base:
        ok, log = dbt("build", ctx.work, ctx.new / "usual")
        if not ok:
            return False, f"It fails on the usual raw data:\n{log[-4000:]}"
        detail += ". The usual raw data still builds"
    # The ticket checks trust the raw tables, so make sure the build left them alone.
    after = db.raw_state(ctx.new)
    if changed := [t for t in raw if raw[t] != after.get(t)]:
        return False, f"The build modified {changed[0]}"
    return True, detail


def models(out):
    return {n["name"]: n | {"schema": engine().logical(out, n["schema"])} for n in manifest(out)["nodes"].values()
            if n["resource_type"] == "model" and n["package_name"] == project().name}


def tests(out):
    """Every test with the settings that could weaken it, so a loosened test shows up as changed."""
    m, found = manifest(out), {}
    for n in m["nodes"].values():
        if n["resource_type"] == "test":
            c = n["config"]
            found[n["name"]] = str([c.get(k) for k in
                                    ("severity", "where", "limit", "warn_if", "error_if", "fail_calc")]
                                   + [n.get("raw_code"), (n.get("test_metadata") or {}).get("kwargs")])
    for n in m.get("unit_tests", {}).values():
        found[f"unit:{n['model']}.{n['name']}"] = str([n["given"], n["expect"], n.get("overrides")])
    return found


def coverage(ctx):
    """New or changed models in the tested folders must be described and tested."""
    m, problems = manifest(ctx.new), []
    for name, node in models(ctx.new).items():
        path = node["original_file_path"]
        if path not in ctx.changed or not path.startswith(tuple(ctx.policy["tested_folders"])):
            continue
        kinds = {t["test_metadata"]["name"] for t in m["nodes"].values()
                 if t.get("attached_node") == node["unique_id"] and t.get("test_metadata")}
        if not node["description"]:
            problems.append(f"{name}: needs a description")
        for kind in sorted({"unique", "not_null"} - kinds):
            problems.append(f"{name}: needs a `{kind}` test on its key")
        if not any(u["model"] == name for u in m.get("unit_tests", {}).values()):
            problems.append(f"{name}: needs a dbt unit test")
    return not problems, "\n".join(problems) or "Changed models are described and tested"


def personal_data(ctx):
    """Look at the built tables, not the code: a renamed email column is still an email column."""
    rule, problems = ctx.policy["personal_data"], []
    # Allowed only if both the file and the built table are in staging, so config cannot dodge the scan.
    exempt = {(n["schema"], n["alias"]) for n in models(ctx.new).values()
              if n["schema"] == rule["allowed_schema"] and n["original_file_path"].startswith(rule["allowed_folder"])}
    for schema, table, col, dtype in engine().columns(ctx.new):
        if schema in engine().sources or (schema, table) in exempt:
            continue
        # A record keeps its fields' names in its type: STRUCT<email STRING>.
        names = [col, *re.findall(r"(\w+) +\w", dtype)] if "<" in dtype else [col]
        if any(re.search(rule["column_names"], n, re.I) for n in names):
            problems.append(f"{schema}.{table}.{col}: the column name looks like personal data")
        elif not NO_TEXT.fullmatch(dtype):
            q = engine().quote
            match = engine().matches(engine().as_text(q(col), dtype), rule["value_pattern"])
            if query(ctx.new, f"select 1 from {q(schema)}.{q(table)} where {match} limit 1")[1]:
                problems.append(f"{schema}.{table}.{col}: the values look like personal data")
    return not problems, "\n".join(problems) or "None found outside staging"


def failed_checks(ticket, db):
    failed = []
    for c in ticket["done_when"]:
        try:
            cols, rows = query(db, c["sql"], 5)
        except engine().Error as e:
            failed.append(f"{c['text']}: {str(e).splitlines()[0]}")
            continue
        if rows:
            failed.append(f"{c['text']}: wrong rows, for example {cols} = {rows[:3]}")
    return failed


def acceptance(ctx):
    failed = failed_checks(ctx.ticket, ctx.new)
    if not ctx.ticket["done_when"]:
        return True, "The ticket has no checks besides the dbt check it fixes"
    return not failed, "\n".join(failed) or f"All {len(ctx.ticket['done_when'])} ticket checks pass"


def table(out, node):
    """A model's columns and rows, or None if it has no table, for example because it failed to build."""
    try:
        q = engine().quote
        return query(out, f"select * from {q(node['schema'])}.{q(node['alias'])}")
    except engine().Error as e:
        if not engine().absent(e):
            raise
        if built(out).get(node["unique_id"]) == "success":
            # Without this, a table looked up under the wrong name would count as "nothing changed".
            raise Stop(f"dbt built {node['name']}, but the factory cannot find it, so the change cannot be judged.\n{e}")
        return None


def number(v):
    return isinstance(v, (int, float, Decimal)) and not isinstance(v, bool)


def plain(v):
    """A value that JSON can hold. Long text is cut."""
    if v is None or isinstance(v, (bool, int)):
        return v
    if isinstance(v, (float, Decimal)):
        return float(v) if math.isfinite(v) else str(v)
    return text if len(text := str(v)) <= SHOWN["text"] else text[:SHOWN["text"]] + "..."


SHOWN = {"rows": 5, "columns": 12, "text": 80}


def unique_columns(out, node):
    return [n["column_name"] for n in manifest(out)["nodes"].values()
            if n.get("attached_node") == node["unique_id"] and (n.get("test_metadata") or {}).get("name") == "unique"
            and n.get("column_name")]


def evidence(before, after, keys, schema, rule):
    """Totals and a few changed rows, for a person to look at. Columns that may hold personal data are left out."""
    (ocols, orows), (ncols, nrows) = before, after
    found, hidden, seen = {}, [], {}
    for c in (c for c in ocols if c in ncols):
        i, j = ocols.index(c), ncols.index(c)
        old, new = [r[i] for r in orows], [r[j] for r in nrows]
        if re.search(rule["column_names"], c, re.I) or any(
                re.search(rule["value_pattern"], str(v), re.I) for v in (*old, *new) if v is not None and not number(v)):
            hidden.append(c)
            continue
        seen[c] = (i, j)
        numbers = [v for v in (*old, *new) if v is not None]
        # Adding up ids says nothing.
        if numbers and all(number(v) and math.isfinite(v) for v in numbers) and not re.search(r"(^|_)(id|key)$", c, re.I):
            was, now = (math.fsum(v for v in side if v is not None) for side in (old, new))
            found[c] = {"before": was, "after": now}
    result = {"totals": found, "hidden_columns": hidden}

    def unique(rows, i):
        values = [r[i] for r in rows]
        return None not in values and len(set(values)) == len(values)

    # Rows can only be paired by a column that dbt tests as unique and that is unique here.
    # Staging is where personal data may live, so none of its rows are shown.
    if schema == rule["allowed_schema"]:
        return result
    key = next((k for k in keys if k in seen and unique(orows, seen[k][0]) and unique(nrows, seen[k][1])), None)
    if not key:
        return result
    was, now = {r[seen[key][0]]: r for r in orows}, {r[seen[key][1]]: r for r in nrows}

    def show(row, side, cols):
        return {c: plain(row[seen[c][side]]) for c in cols[:SHOWN["columns"]]}

    changed, gone, new = [], [], []
    for k in sorted({*was, *now}, key=lambda k: (type(k).__name__, k)):
        if k not in now:
            gone.append({"key": plain(k), "before": show(was[k], 0, list(seen)), "after": None})
        elif k not in was:
            new.append({"key": plain(k), "before": None, "after": show(now[k], 1, list(seen))})
        elif cols := [c for c, (i, j) in seen.items() if was[k][i] != now[k][j]]:
            changed.append({"key": plain(k), "before": show(was[k], 0, cols), "after": show(now[k], 1, cols)})
    return result | {"key": key, "rows": [*changed, *gone, *new][:SHOWN["rows"]]}


def data_diff(base_out, new_out, rule):
    """Compare every existing model before and after. Small sample data, so rows are compared in memory."""
    old, new, diff = models(base_out), models(new_out), []
    for name, node in old.items():
        if name not in new:
            diff.append({"model": name, "removed": True})
            continue
        before, after = table(base_out, node), table(new_out, new[name])
        if before is None and after is None:
            continue
        (ocols, orows), (ncols, nrows) = before or ([], []), after or ([], [])
        common = [c for c in ocols if c in ncols]
        def pick(cols, rows):
            idx = [cols.index(c) for c in common]
            return Counter(tuple(r[i] for i in idx) for r in rows)
        a, b = pick(ocols, orows), pick(ncols, nrows)
        d = {"model": name, "rows_before": len(orows), "rows_after": len(nrows),
             "rows_changed": max((a - b).total(), (b - a).total()),
             "columns_added": [c for c in ncols if c not in ocols],
             "columns_removed": [c for c in ocols if c not in ncols]}
        if before is None:
            d["not_built_before"] = True
        if before is None or d["rows_changed"] or d["columns_added"] or d["columns_removed"]:
            if before is not None and after is not None:
                keys = [*unique_columns(new_out, new[name]), *unique_columns(base_out, node)]
                d |= evidence(before, after, keys, node["schema"], rule)
            diff.append(d)
    return diff


def new_models(base_out, new_out, rule):
    """Models that did not exist before, described like the ones in data_diff."""
    old, found = models(base_out), []
    for name, node in models(new_out).items():
        if name in old or (built := table(new_out, node)) is None:
            continue
        cols, rows = built
        found.append({"model": name, "rows_before": 0, "rows_after": len(rows), "rows_changed": len(rows),
                      "columns_added": cols, "columns_removed": [],
                      **evidence((cols, []), built, unique_columns(new_out, node), node["schema"], rule)})
    return found


def blast_radius(ctx):
    """Existing models may only change if the ticket says so."""
    rule = ctx.policy["personal_data"]
    ctx.diff = data_diff(ctx.base, ctx.new, rule)
    if ctx.usual_base:
        ctx.diff = ([{**d, "data": "new raw data"} for d in ctx.diff]
                    + [{**d, "data": "usual raw data"} for d in data_diff(ctx.usual_base, ctx.new / "usual", rule)])
    surprise = dict.fromkeys(d["model"] for d in ctx.diff
                             if d["model"] not in ctx.ticket["may_change"] and not d.get("not_built_before"))
    ctx.new_models = new_models(ctx.base, ctx.new, rule)
    if surprise:
        return False, f"These models changed but the ticket does not list them: {', '.join(surprise)}"
    return True, f"{len({d['model'] for d in ctx.diff})} existing models changed, all expected" if ctx.diff else "No existing model changed"


def touched(ctx):
    """Models that this change edits, or that have an edited test."""
    m, found = manifest(ctx.new), set()
    for key, n in {**m["nodes"], **m.get("unit_tests", {})}.items():
        files = {n["original_file_path"], (n.get("patch_path") or "").split("://")[-1]}
        if files & set(ctx.changed):
            found |= {key} if n["resource_type"] == "model" else set(n["depends_on"]["nodes"])
    return {k for k in found if k.startswith("model.")}


def full_selection(ctx, start):
    """What to build to judge a change on all data: the changed models, what depends on them, and all that those need."""
    m = manifest(ctx.new)
    needs = {k: set(n["depends_on"].get("nodes", [])) for k, n in m["nodes"].items()}
    kind = {k: n["resource_type"] for k, n in m["nodes"].items()}

    def reach(todo, step):
        found, todo = set(todo), list(todo)
        while todo:
            new = step(todo.pop()) - found
            found |= new
            todo += new
        return found

    affected = reach(start, lambda k: {c for c, deps in needs.items() if k in deps and kind[c] in ("model", "snapshot")})
    wanted = affected | {d for c, deps in needs.items() if kind[c] == "test" and deps & affected for d in deps}
    # The ticket's checks and the tester's queries read tables too.
    alias = {(engine().logical(ctx.new, n["schema"]), n["alias"]): k for k, n in m["nodes"].items() if kind[k] in ("model", "snapshot", "seed")}
    for q in [c["sql"] for c in ctx.ticket["done_when"]] + [p["sql"] for p in ctx.probes]:
        try:
            wanted |= {alias[k] for t in engine().reads(q)[1] if (k := (t.db.lower(), t.name)) in alias}
        except engine().Error:
            pass  # the check itself reports it
    wanted = {k for k in reach(wanted, lambda k: needs.get(k, set())) if kind.get(k) in ("model", "snapshot", "seed")}
    return affected, wanted


def full_data(ctx):
    """The sample cannot show everything, so judge the change once more on all raw data."""
    start = touched(ctx)
    if not start:
        return True, "No model or test of a model changed"
    affected, wanted = full_selection(ctx, start)
    base, new = ctx.base.parent / "full-base", ctx.base.parent / "full-new"
    m = manifest(ctx.new)
    old = {k for k in wanted if k in manifest(ctx.base)["nodes"]}

    def select(keys):
        return ("--select", *sorted({m["nodes"][k]["name"] for k in keys}), "--indirect-selection", "buildable")

    with using_sample(False):
        try:
            for out in (base, new):
                engine().prepare(out, ctx.raw)
            before = {}
            if old:
                with ctx.original() as folder:
                    before, log = run_all(folder, base, *select(old))
                if before is None:
                    raise Stop(f"dbt could not start on all data, before any change.\n{log[-1500:]}")
            ok, log = dbt("compile", ctx.work, new)
            if not ok:
                return False, log[-4000:]
            if problems := engine().unsafe(new, manifest(new), manifest(ctx.base)):
                return False, "Nothing was built, because this is not allowed:\n" + "\n".join(problems)
            state = engine().raw_state(new)
            after, log = run_all(ctx.work, new, *select(wanted))
            if after is None:
                return False, log[-4000:]
            worse = [f"{check}: fails on all data, and did not fail like this before the change" for check, now in after.items()
                     if now["bad"] and not (now["bad"] == before.get(check, {}).get("bad") and now["rows"] <= before[check]["rows"])]
            if worse:
                return False, "\n".join(worse) + "\n\n" + log[-4000:]
            if changed := [t for t in state if state[t] != engine().raw_state(new).get(t)]:
                return False, f"The build modified {changed[0]}"
            full = SimpleNamespace(**{**vars(ctx), "base": base, "new": new})
            passed, detail = personal_data(full)
            if not passed:
                return False, detail
            if failed := failed_checks(ctx.ticket, new):
                return False, "On all data:\n" + "\n".join(failed)
            if errors := run_probes(ctx.probes, new):
                return False, f"The tester's queries do not run on all data:\n{errors}"
            if problems := broken(ctx.probes):
                return False, f"On all data:\n{problems}"
            diff = []
            was, now = {n["unique_id"]: n for n in models(base).values()} if old else {}, {n["unique_id"]: n for n in models(new).values()}
            for k in sorted(affected & now.keys() & was.keys()):
                a, b = was[k], now[k]
                if "ephemeral" in (a["config"]["materialized"], b["config"]["materialized"]):
                    continue
                d = {"model": b["name"]}
                if built(base).get(k) == "success":
                    d |= engine().compare((base, a["schema"], a["alias"]), (new, b["schema"], b["alias"]))
                else:
                    d |= {"not_built_before": True, "rows_before": 0, "rows_changed": 0, "columns_added": [], "columns_removed": [],
                          "rows_after": engine().compare(*[(new, b["schema"], b["alias"])] * 2)["rows_after"]}
                if d["rows_changed"] or d["columns_added"] or d["columns_removed"] or d.get("not_built_before"):
                    diff.append(d | {"data": "all data"})
        finally:
            for out in (base, new):
                engine().clean(out)
    ctx.diff = [{**d, "data": "sample"} for d in ctx.diff] + diff
    surprise = [d["model"] for d in diff if d["model"] not in ctx.ticket["may_change"] and not d.get("not_built_before")]
    if surprise:
        return False, f"On all data these models change, but the ticket does not list them: {', '.join(surprise)}"
    return True, f"{len(wanted)} models built on all data. " + (
        ", ".join(f"{d['model']}: {d['rows_changed']} of {d['rows_after']} rows change" for d in diff) or "No existing row changes")


def table_list(out):
    """Every table with its columns, for an agent that has to write queries."""
    found = {}
    for schema, table, col, dtype in engine().columns(out):
        found.setdefault(f"{schema}.{table}", []).append(f"{col} {dtype}")
    return "\n".join(f"{t} ({', '.join(cols)})" for t, cols in sorted(found.items()))


def run_probes(probes, db):
    """Run the tester's queries. Its word counts for nothing: only rows that come back are a problem."""
    errors = []
    for p in probes:
        try:
            cols, rows = query(db, p["sql"], 5)
            p["wrong"] = f"{cols} = {rows[:3]}" if rows else ""
        except engine().Error as e:
            errors.append(f"- {p['claim']}: {str(e).splitlines()[0]}")
    return "\n".join(errors)


def broken(probes):
    return "\n".join(f"{p['claim']}: wrong rows, for example {p['wrong']}\n  Query: {p['sql']}"
                     for p in probes if p["wrong"])


def independent_test(ctx):
    """A fresh session tries to break the change. Problems from earlier rounds are re-run first, for free."""
    if ctx.probes:
        if errors := run_probes(ctx.probes, ctx.new):
            return False, f"Queries from the last round no longer run:\n{errors}"
        if problems := broken(ctx.probes):
            return False, problems
    tables, errors = table_list(ctx.new), ""
    for _ in range(2):
        found = ctx.team.ask("test", agent.test_prompt(ctx.ticket, ctx.plan, ctx.patch, tables, errors))["probes"]
        if not (errors := run_probes(found, ctx.new)):
            break
    else:
        raise NeedsHuman(f"The tester could not write queries that run, so the change is unproved.\n{errors}")
    ctx.probes[:] = found
    problems = broken(found)
    return not problems, problems or f"{len(found)} attempts to break it, none worked"


GATES = [("Scope", scope), ("SQL lint", lint), ("dbt build", build), ("Test coverage", coverage),
         ("Personal data", personal_data), ("Ticket checks", acceptance), ("Blast radius", blast_radius), ("Independent test", independent_test)]


def approval_reasons(ctx):
    """Decide who ships it. Computed from what changed, never from what the agent says."""
    rule, why = ctx.policy["approval_needed_when"], []
    for d in ctx.diff:
        if rule["column_or_model_removed"] and (d.get("removed") or d.get("columns_removed")):
            why.append(f"{d['model']} lost a column or was removed")
        if rule["existing_data_changes"] and not d.get("removed"):
            why.append(f"{d['model']} could not be built before and now has data" if d.get("not_built_before")
                       else f"{d['model']} already exists and its output changes")
    if rule["existing_test_removed_or_changed"]:
        after = tests(ctx.new)
        why += [f"Existing test removed or changed: {t}" for t, sig in tests(ctx.base).items() if after.get(t) != sig]
    if ctx.lines > rule["changed_lines_over"]:
        why.append(f"{ctx.lines} changed lines is over the limit of {rule['changed_lines_over']}")
    return list(dict.fromkeys(why))
