"""Run dbt-factory tickets in Airflow. A passed ticket becomes a pull request. Nothing is ever merged from here.

    check -> work -> open_pull_request
                  -> ask -> answer -> run_again     (when the ticket needs a person)

Airflow 2 cannot wait for an answer. There `ask` ends the run and links to a new one, where you fill in `decision`.

Put this file in your Airflow DAGs folder and set your projects at the bottom. It needs Airflow 2.8 or newer (3.1 or
newer for Airflow 3) and nothing else in Airflow's own Python: dbt-factory runs from its own environment on the worker.
"""
import base64
import hashlib
import inspect
import json
import os
import re
import shutil
import signal
import subprocess
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from datetime import timedelta
from pathlib import Path

from airflow import __version__ as airflow_version

AIRFLOW_2 = airflow_version.startswith("2.")
if AIRFLOW_2:
    from airflow.configuration import conf
    from airflow.decorators import task
    from airflow.exceptions import AirflowFailException
    from airflow.hooks.base import BaseHook
    from airflow.io.path import ObjectStoragePath
    from airflow.models import DAG, BaseOperator, Param
else:
    from airflow.providers.standard.operators.hitl import HITLOperator
    from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
    from airflow.sdk import DAG, BaseHook, BaseOperator, ObjectStoragePath, Param, task
    try:
        from airflow.sdk.exceptions import AirflowFailException
    except ImportError:  # before Airflow 3.2
        from airflow.exceptions import AirflowFailException

ANSWER, STOP = "Run again with my answer", "Stop here"

# All the factory gets to see of the worker's environment. Airflow's own settings and connections stay out of it,
# and so does the GitHub token, because Claude and dbt run inside the factory.
PASSED_ON = ("PATH", "HOME", "LANG", "TMPDIR", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy",
             "no_proxy", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS",
             "GOOGLE_APPLICATION_CREDENTIALS", "CLOUDSDK_CONFIG", "GOOGLE_CLOUD_PROJECT")
PASSED_ON_PREFIXES = ("AWS_", "ANTHROPIC_", "CLAUDE_", "FACTORY_")


def token(conn_id):
    return BaseHook.get_connection(conn_id).password


def git(*args, cwd=None, github=None):
    """Run git. The token goes through the environment, so it is not saved in the clone or shown in the process list."""
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    if github and github["conn_id"]:
        login = base64.b64encode(f"x-access-token:{token(github['conn_id'])}".encode()).decode()
        env |= {"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": f"http.{github['url']}.extraheader",
                "GIT_CONFIG_VALUE_0": f"Authorization: Basic {login}"}
    p = subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(f"git {args[0]} failed: {p.stderr.strip()}")
    return p.stdout.strip()


def github_api(github, method, path, body=None):
    request = urllib.request.Request(
        f"{github['api']}/repos/{github['repo']}{path}", method=method, data=json.dumps(body).encode() if body else None,
        headers={"Accept": "application/vnd.github+json", "User-Agent": "dbt-factory",
                 **({"Authorization": f"Bearer {token(github['conn_id'])}"} if github["conn_id"] else {})})
    try:
        with urllib.request.urlopen(request, timeout=60) as answer:
            return json.load(answer)
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"GitHub refused {method} {path}: {e.code} {e.read().decode()[:500]}")


def open_pulls(github):
    """Branch name and address of every open pull request made from this repository."""
    found, page = {}, 1
    while True:
        pulls = github_api(github, "GET", f"/pulls?state=open&per_page=100&page={page}")
        for p in pulls:
            if (p["head"].get("repo") or {}).get("full_name", "").lower() == github["repo"].lower():
                found[p["head"]["ref"]] = p["html_url"]
        if len(pulls) < 100:
            return found
        page += 1


def short_hash(*parts):
    return hashlib.sha256("\n".join(parts).encode()).hexdigest()[:8]


class FactoryWork(BaseOperator):
    """The whole ticket, from plan to tested commit, in a fresh clone on one worker. Passes on a pushed branch.

    It is one task on purpose. The steps share a git worktree and built tables, and go round up to three times. What
    must outlive a worker is what was paid for, so each answer from Claude is copied to `answers` as soon as it is in.
    """

    template_fields = ("ticket", "decision", "replay", "base_commit")

    def __init__(self, *, ticket, decision, replay, base_commit, github, base, project_dir, factory, claude_conn_id,
                 max_usd, answers, env, **kwargs):
        super().__init__(**kwargs)
        self.ticket, self.decision, self.replay, self.base_commit = ticket, decision, replay, base_commit
        self.github, self.base, self.project_dir, self.factory = github, base, project_dir, factory
        self.claude_conn_id, self.max_usd, self.answers, self.env = claude_conn_id, max_usd, answers, env
        self._process = None

    def execute(self, context):
        run_id = short_hash(context["dag"].dag_id, context["run_id"])
        folder = Path(tempfile.mkdtemp(prefix="dbt-factory-"))
        saved = ObjectStoragePath(self.answers) / run_id
        try:
            return self.work(folder, saved, run_id)
        finally:
            self.on_kill()
            shutil.rmtree(folder, ignore_errors=True)

    def work(self, folder, saved, run_id):
        clone, paid = folder / "clone", folder / "paid"
        git("clone", "--quiet", "--single-branch", "--branch", self.base, self.github["url"], str(clone), github=self.github)
        git("reset", "--quiet", "--hard", self.base_commit, cwd=clone)
        project = clone / self.project_dir
        env = self.environment(folder, run_id)
        if any((project / f).exists() for f in ("packages.yml", "dependencies.yml")):
            subprocess.run([str(Path(self.factory).parent / "dbt"), "deps"], cwd=project, check=True,
                           env={k: env[k] for k in env if not k.startswith(PASSED_ON_PREFIXES)})

        command = [self.factory, "run", self.ticket, "--no-ship"]
        if self.decision:
            command += [f"--decision={self.decision}"]
        if str(self.replay) == "True":
            command += ["--agent", "replay"]
        else:
            copy_down(saved, paid)
            command += ["--resume", str(paid), "--max-usd", str(self.max_usd)]
        self._process = subprocess.Popen(command, cwd=project, env=env, text=True, start_new_session=True,
                                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        copied, lines = {}, []
        for line in self._process.stdout:
            self.log.info("%s", line.rstrip())
            lines.append(line.rstrip())
            copy_up(paid, saved, copied)
        self._process.wait()
        copy_up(paid, saved, copied)

        state = project / ".factory/runs" / self.ticket
        if not (state / "run.json").exists():
            why = "\n".join(lines[-20:]).split("Stopped: ")[-1]
            raise AirflowFailException(why)  # the ticket or the project is not ready, and trying again will not help
        run = json.loads((state / "run.json").read_text())
        spent = sum(sum(json.loads(f.read_text()).values()) for f in paid.glob("*/spent.json"))
        result = {"status": run["status"], "note": run["note"][:4000], "title": run["title"], "cost_usd": round(spent, 2),
                  "reasons": run.get("reasons", []), "branch": f"factory/{self.ticket}-{run_id}",
                  "page": (state / "review.md").read_text().split("\n## Code\n")[0][:50000]}
        self.log.info("%s: %s. Claude cost $%.2f over all tries.", result["status"], result["note"], spent)
        if run["status"] == "blocked":
            raise AirflowFailException(run["note"])
        if run["status"] not in ("ready", "awaiting_approval", "needs_human"):
            raise RuntimeError(run["note"])  # something outside the ticket, so Airflow may try again
        if run["status"] != "needs_human":
            # Forced, because an earlier try of this same run may have pushed. No other run uses this branch name.
            git("push", "--quiet", "--force", "origin", f"{run['commit']}:refs/heads/{result['branch']}", cwd=clone, github=self.github)
        return result

    def environment(self, folder, run_id):
        env = {k: v for k, v in os.environ.items() if k in PASSED_ON or k.startswith(PASSED_ON_PREFIXES)}
        env |= {"FACTORY_NAMESPACE": f"r{run_id}", **self.env}
        if self.claude_conn_id and str(self.replay) != "True":
            # Nothing else on the worker may decide who pays.
            for k in ("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"):
                env.pop(k, None)
            secret = token(self.claude_conn_id)
            env["CLAUDE_CODE_OAUTH_TOKEN" if secret.startswith("sk-ant-oat") else "ANTHROPIC_API_KEY"] = secret
            env["CLAUDE_CONFIG_DIR"] = str(folder / "claude")
        return env

    def on_kill(self):
        """Stop paying, and give the factory time to remove its tables."""
        if self._process and self._process.poll() is None:
            self._process.send_signal(signal.SIGTERM)
            try:
                self._process.wait(timeout=60)
            except subprocess.TimeoutExpired:
                os.killpg(self._process.pid, signal.SIGKILL)


def copy_up(folder, saved, copied):
    for f in folder.glob("*/*.json"):
        if copied.get(f) != (stamp := f.stat().st_mtime_ns):
            target = saved / f.parent.name
            target.mkdir(parents=True, exist_ok=True)
            (target / f.name).write_text(f.read_text())
            copied[f] = stamp


def copy_down(saved, folder):
    if saved.exists():
        for d in saved.iterdir():
            (folder / d.name).mkdir(parents=True, exist_ok=True)
            for f in d.iterdir():
                (folder / d.name / f.name).write_text(f.read_text())


def factory_dag(dag_id, repo, *, base="main", project_dir=".", factory="/opt/dbt-factory/bin/factory",
                github_conn_id="factory_github", claude_conn_id="factory_claude", answers=None, max_usd=5.0, at_once=1,
                retries=2, retry_delay=timedelta(minutes=2), hours_per_try=3, days_to_answer=7, notifiers=(), env=None,
                git_url=None, github_api_url="https://api.github.com", **dag_options):
    """One DAG for one dbt project.

    repo            GitHub repository, as owner/name
    base            branch the work starts from, and that pull requests go to
    project_dir     folder of the dbt project inside the repository
    factory         the `factory` command on the worker, in its own virtual environment
    github_conn_id  Airflow connection whose password is a GitHub token
    claude_conn_id  Airflow connection whose password is an Anthropic API key, or a token from `claude setup-token`.
                    None uses the worker's own environment, for example for Bedrock
    answers         folder for the answers that were paid for, so a retry can reuse them. With more than one worker
                    it must be shared, such as s3://aws_conn@bucket/folder. Old ones may be deleted
    max_usd         spending cap for one run of a ticket, over all its tries
    at_once         how many tickets may be worked on at the same time
    days_to_answer  how long a question waits for a person (Airflow 3)
    notifiers       Airflow notifiers to call when a question is waiting
    env             more environment variables for the factory, such as FACTORY_MODEL
    """
    github = {"repo": repo, "url": git_url or f"https://github.com/{repo}.git", "api": github_api_url, "conn_id": github_conn_id}
    answers = answers or f"file://{os.environ.get('AIRFLOW_HOME', Path.home() / 'airflow')}/dbt-factory"
    one_ticket = {"retries": retries, "retry_delay": retry_delay}

    with DAG(dag_id, schedule=None, catchup=False, doc_md=__doc__, render_template_as_native_obj=False, params={
        # Empty by default and checked in `check`, because Airflow 3.1 cannot ask a question in a DAG with a required field.
        "ticket": Param(None, type=["null", "string"], pattern="^[A-Z]+-[A-Z0-9-]+$", description=f"A ready ticket committed to {base}, such as DATA-101"),
        "decision": Param("", type="string", description="Your answer, if an earlier run stopped with a question"),
        "replay": Param(False, type="boolean", description="Use the recorded answers in the repository. Free, for trying things out"),
    }, **{"tags": ["dbt-factory"], **dag_options}) as dag:

        @task(**one_ticket)
        def check(params, run_id):
            """Before anything is paid: is this ticket already waiting in a pull request, and where does the work start?"""
            ticket, mine = params["ticket"], short_hash(dag_id, run_id)
            if not ticket:
                raise AirflowFailException("Say which ticket to work on, such as DATA-101.")
            for branch, url in open_pulls(github).items():
                if re.fullmatch(f"factory/{ticket}(-[0-9a-f]{{8}})?", branch) and not branch.endswith(f"-{mine}"):
                    raise AirflowFailException(f"{ticket} already has an open pull request: {url}. Merge or close it first.")
            if not (found := git("ls-remote", github["url"], f"refs/heads/{base}", github=github)):
                raise AirflowFailException(f"There is no branch {base} in {repo}.")
            return found.split()[0]

        commit = check()
        work = FactoryWork(
            task_id="work", ticket="{{ params.ticket }}", decision="{{ params.decision }}", replay="{{ params.replay }}",
            base_commit=commit, github=github, base=base, project_dir=project_dir, factory=factory,
            claude_conn_id=claude_conn_id, max_usd=max_usd, answers=answers, env=env or {},
            max_active_tis_per_dag=at_once, execution_timeout=timedelta(hours=hours_per_try), **one_ticket)

        @task.branch
        def route(result):
            return "ask" if result["status"] == "needs_human" else "open_pull_request"

        @task(**one_ticket)
        def open_pull_request(result, params, run_id):
            if url := open_pulls(github).get(result["branch"]):
                return url  # an earlier try got this far
            careful = "**Look closely:** " + "; ".join(result["reasons"]) if result["reasons"] else "Low risk: it only adds new things."
            body = (f"{careful}\n\nMerging this is the approval. Made by dbt-factory in the Airflow run `{run_id}`, "
                    f"for ${result['cost_usd']:.2f}.\n\n{result['page']}")
            pull = github_api(github, "POST", "/pulls", {
                "title": f"{params['ticket']}: {result['title']}"[:250], "head": result["branch"], "base": base,
                "body": body.replace("@", "@\u200b")})  # so text from a ticket cannot notify people
            return pull["html_url"]

        choice = route(work.output)
        choice >> open_pull_request(work.output)
        if AIRFLOW_2:
            choice >> end_with_question(dag_id, notifiers)(work.output)
        else:
            choice >> wait_for_answer(dag_id, days_to_answer, notifiers)
    return dag


def end_with_question(dag_id, notifiers):
    """Airflow 2: fail, so that the question is seen, with a link to a form that is already filled in."""
    @task(on_failure_callback=list(notifiers))
    def ask(result, params):
        fields = urllib.parse.urlencode({"ticket": params["ticket"], "decision": params["decision"], "replay": json.dumps(params["replay"])})
        raise AirflowFailException(
            f"{params['ticket']} needs your decision.\n\n{result['note']}\n\nTo go on, write your answer under decision here, "
            f"below any earlier one: {conf.get('webserver', 'base_url')}/dags/{dag_id}/trigger?{fields}\nThat is a new run with "
            "its own budget. If the ticket itself is wrong, fix it in the repository and run it again.")

    return ask


def wait_for_answer(dag_id, days_to_answer, notifiers):
    """Airflow 3: ask on the Required Actions page, and start a new run with the answer."""
    # Waiting takes no worker slot. Airflow 3.1 calls the time limit execution_timeout; later versions renamed it.
    limit = "response_timeout" if "response_timeout" in inspect.signature(HITLOperator).parameters else "execution_timeout"
    ask = HITLOperator(
        task_id="ask", subject="{{ params.ticket }} needs your decision",
        body="{{ ti.xcom_pull(task_ids='work')['note'] }}\n\nAn answer starts a new run with its own budget. "
             "If the ticket itself is wrong, stop here, fix it in the repository and run it again.",
        options=[ANSWER, STOP], defaults=STOP, notifiers=list(notifiers),
        params={"answer": Param("", type="string", description="What the factory should do")},
        **{limit: timedelta(days=days_to_answer)})

    @task.short_circuit
    def answer(reply, params):
        """Settings for the next run: everything decided so far. Or nothing, which ends it here."""
        if reply["chosen_options"] != [ANSWER]:
            return None
        if not (text := (reply["params_input"].get("answer") or "").strip()):
            raise AirflowFailException("The answer was empty. Run the ticket again with your answer under decision.")
        return {**{k: params[k] for k in ("ticket", "replay")}, "decision": "\n".join(filter(None, [params["decision"], text]))}

    again = TriggerDagRunOperator(
        task_id="run_again", trigger_dag_id=dag_id, trigger_run_id="{{ run_id }}__answered", skip_when_already_exists=True,
        conf="{{ ti.xcom_pull(task_ids='answer') | tojson }}")

    ask >> answer(ask.output) >> again
    return ask


# One line for each dbt project.
factory_dag("dbt_factory", repo="your-name/your-dbt-project")
