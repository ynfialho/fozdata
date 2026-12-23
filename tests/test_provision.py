"""deploy/railway/provision.sh against a fake ``railway`` CLI."""

import json
import os
import shutil
import stat
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml
from foz_bronze.ddl import table_name

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "deploy" / "railway" / "provision.sh"
MANIFEST = REPO / "deploy" / "railway" / "environment.toml"
SOURCES = REPO / "transform" / "models" / "sources.yml"
NEVER_INGESTED_IN_DEV = ["receita_cnpj__companies", "receita_cnpj__establishments"]
SAMPLE_VALUE = "s3cr3t-value-never-printed"
WEB_SECRETS = {
    "FOZ_PORTAL_API_KEY": SAMPLE_VALUE,
    "FOZ_PORTAL_AUTH_USER": SAMPLE_VALUE,
    "FOZ_PORTAL_AUTH_PASSWORD_HASH": SAMPLE_VALUE,
    "FOZ_PORTAL_SESSION_SECRET": SAMPLE_VALUE,
}
SECRETS = {"FOZ_CGU_API_KEY": SAMPLE_VALUE, **WEB_SECRETS}
PROJECT = "fozdata"
MISSING_SECRET = 3
USAGE = 2
FAKE_RAILWAY = """#!{python}
import json
import os
import sys

state_path = os.environ["FAKE_STATE"]
with open(state_path) as handle:
    state = json.load(handle)
args = sys.argv[1:]
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(json.dumps(args) + "\\n")


def option(name):
    return args[args.index(name) + 1] if name in args else None


def env_state():
    name = option("--environment") or state["linked"]
    empty = {{"services": {{}}, "buckets": []}}
    return state["environments"].setdefault(name, empty)


def save():
    with open(state_path, "w") as handle:
        json.dump(state, handle)


if args[:2] == ["status", "--json"]:
    print(json.dumps({{"id": "p1", "name": state["project"]}}))
elif args[:2] == ["environment", "list"]:
    print(json.dumps({{"environments": [
        {{"id": "env-" + name, "name": name}} for name in state["environments"]
    ]}}))
elif args[:2] == ["environment", "new"]:
    state["environments"][args[2]] = {{"services": {{}}, "buckets": []}}
    save()
elif args[:2] == ["environment", "link"]:
    state["linked"] = args[2]
    save()
elif args[:2] == ["service", "list"]:
    services = state["environments"][option("--environment")]["services"]
    print(json.dumps([{{"id": "id-" + name, "name": name}} for name in services]))
elif args[0] == "api":
    query, variables = args[1], json.loads(option("--variables"))
    linked = variables.get("e", "env-" + state["linked"]).removeprefix("env-")
    services = state["environments"][linked]["services"]
    if "serviceInstanceUpdate" in query:
        state["crons"][variables["s"].removeprefix("id-")] = None
        save()
    elif "serviceUpdate" in query:
        old = variables["id"].removeprefix("id-")
        services[variables["name"]] = services.pop(old)
        save()
    else:
        name = variables["s"].removeprefix("id-")
        print(json.dumps({{"data": {{"variables": services[name]}}}}))
elif args[0] == "add":
    services = env_state()["services"]
    database = option("--database")
    templates = {{"postgres": "Postgres", "redis": "Redis"}}
    name = templates.get(database) or option("--service")
    if len(services) >= int(os.environ.get("FAKE_LIMIT", "99")):
        sys.exit("Free plan resource provision limit exceeded")
    services[name] = {{}}
    save()
elif args[:2] == ["bucket", "list"]:
    print(json.dumps([{{"name": name}} for name in env_state()["buckets"]]))
elif args[:2] == ["bucket", "create"]:
    env_state()["buckets"].append(args[2])
    save()
elif args[:2] == ["deployment", "list"]:
    status = state.get("deployments", {{}}).get(option("--service"))
    print(json.dumps([{{"status": status}}] if status else []))
elif args[0] == "down":
    state["deployments"][option("--service")] = "REMOVED"
    save()
elif args[:2] == ["environment", "config"]:
    crons = state.get("crons", {{}})
    services = {{
        "id-" + name: {{"deploy": {{"cronSchedule": cron}}}}
        for name, cron in crons.items()
    }}
    print(json.dumps({{"services": services}}))
elif args[0] == "domain":
    domains = state.setdefault("domains", {{}})
    key = option("--environment") + "/" + option("--service")
    if args[1] == "list":
        found = [{{"domain": d}} for d in domains.get(key, [])]
        print(json.dumps({{"domains": found}}))
    else:
        domains.setdefault(key, []).append(key.replace("/", "-") + ".up.railway.app")
        save()
elif args[:2] == ["variable", "set"]:
    variables = env_state()["services"][option("--service")]
    if "--stdin" in args:
        variables[args[2]] = sys.stdin.read()
    else:
        key, _, value = args[2].partition("=")
        variables[key] = value
    save()
else:
    sys.exit("unexpected railway call: " + " ".join(args))
"""
MUTATIONS = (
    ("environment", "new"),
    ("down",),
    ("add",),
    ("bucket", "create"),
    ("domain", "--service"),
    ("variable", "set"),
)


def manifest() -> dict[str, Any]:
    with MANIFEST.open("rb") as handle:
        return tomllib.load(handle)


def app_services() -> list[str]:
    services: dict[str, Any] = manifest()["services"]
    return sorted(services)


class Fake:
    def __init__(self, tmp_path: Path, state: dict[str, object]) -> None:
        self.bin = tmp_path / "bin"
        self.bin.mkdir()
        fake = self.bin / "railway"
        fake.write_text(FAKE_RAILWAY.format(python=sys.executable), encoding="utf-8")
        fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
        self.state_path = tmp_path / "state.json"
        self.state_path.write_text(
            json.dumps({"project": PROJECT, "linked": "", **state})
        )
        self.log_path = tmp_path / "log"
        self.log_path.write_text("")

    def environment(self, limit: int = 99) -> dict[str, str]:
        environ = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("FOZ_")
        }
        return {
            **environ,
            "PATH": f"{self.bin}:{os.environ['PATH']}",
            "FAKE_STATE": str(self.state_path),
            "FAKE_LOG": str(self.log_path),
            "FAKE_LIMIT": str(limit),
        }

    def run(
        self,
        *args: str,
        secrets: dict[str, str] | None = None,
        stdin: str = "",
        limit: int = 99,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [shutil.which("bash") or "bash", str(SCRIPT), *args],
            env={**self.environment(limit), **(secrets or {})},
            input=stdin,
            capture_output=True,
            text=True,
            check=False,
        )

    @property
    def state(self) -> dict[str, Any]:
        return json.loads(self.state_path.read_text())

    def services(self, environment: str) -> dict[str, dict[str, str]]:
        services: dict[str, dict[str, str]] = self.state["environments"][environment][
            "services"
        ]
        return services

    def calls(self) -> list[list[str]]:
        return [json.loads(line) for line in self.log_path.read_text().splitlines()]

    def mutations(self) -> list[list[str]]:
        return [
            call
            for call in self.calls()
            if any(tuple(call[: len(m)]) == m for m in MUTATIONS)
            or (call[0] == "api" and "mutation" in call[1])
        ]


@pytest.fixture
def empty(tmp_path: Path) -> Fake:
    return Fake(tmp_path, {"environments": {}})


def test_manifest_services_match_the_deploy_folders() -> None:
    folders = sorted(path.parent.name for path in SCRIPT.parent.glob("*/railway.toml"))
    assert app_services() == folders


def test_prod_overrides_the_daily_list_and_dev_takes_a_sample() -> None:
    config = manifest()
    environments: dict[str, Any] = config["environments"]
    base: str = config["services"]["pipeline"]["variables"]["FOZ_JOBS_DAILY"]
    prod: dict[str, str] = environments["prod"]["services"]["pipeline"]["variables"]
    assert "receita_cnpj" not in base
    assert "receita_cnpj" in prod["FOZ_JOBS_DAILY"]
    dev: dict[str, str] = environments["dev"]["services"]["pipeline"]["variables"]
    assert "FOZ_JOBS_DAILY" not in dev
    assert dev["FOZ_JOBS_MAX_RECORDS"] == "500"
    assert "FOZ_JOBS_MAX_RECORDS" not in base_variables(config)
    assert "FOZ_JOBS_MAX_RECORDS" not in prod


def base_variables(config: dict[str, Any]) -> dict[str, str]:
    variables: dict[str, str] = config["services"]["pipeline"]["variables"]
    return variables


def test_fresh_environment_is_created_with_everything(empty: Fake) -> None:
    result = empty.run("dev", secrets=SECRETS)
    assert result.returncode == 0, result.stderr
    assert "environment dev matches environment.toml" in result.stdout
    services = empty.services("dev")
    assert sorted(services) == sorted(["Postgres", "Redis", *app_services()])
    assert services["pipeline"]["FOZ_CGU_API_KEY"] == SAMPLE_VALUE
    assert services["pipeline"]["FOZ_DATABASE_URL"] == "${{Postgres.DATABASE_URL}}"
    assert "receita_cnpj" not in services["pipeline"]["FOZ_JOBS_DAILY"]
    assert services["api"]["FOZ_API_WORKERS"] == "2"
    assert services["pipeline"]["FOZ_JOBS_MAX_RECORDS"] == "500"
    assert "FOZ_CGU_API_KEY" not in services["api"]
    assert empty.state["environments"]["dev"]["buckets"] == ["lake"]
    assert SAMPLE_VALUE not in result.stdout + result.stderr
    assert SAMPLE_VALUE not in empty.log_path.read_text()


def test_prod_gets_its_override(empty: Fake) -> None:
    result = empty.run("prod", secrets=SECRETS)
    assert result.returncode == 0, result.stderr
    assert "receita_cnpj" in empty.services("prod")["pipeline"]["FOZ_JOBS_DAILY"]
    assert "FOZ_JOBS_MAX_RECORDS" not in empty.services("prod")["pipeline"]
    assert empty.services("prod")["pipeline"]["FOZ_JOBS_LOOKBACK_DAYS"] == "7"


def test_dev_runs_the_lake_engine_and_names_its_empty_sources(empty: Fake) -> None:
    result = empty.run("dev", secrets=SECRETS)
    assert result.returncode == 0, result.stderr
    pipeline = empty.services("dev")["pipeline"]
    assert pipeline["FOZ_JOBS_ENGINE"] == "lake"
    named = pipeline["FOZ_DBT_LAKE_ALLOW_EMPTY"].split(",")
    assert set(NEVER_INGESTED_IN_DEV) <= set(named)
    assert set(named) <= bronze_sources()


def bronze_sources() -> set[str]:
    return {
        table["name"]
        for source in yaml.safe_load(SOURCES.read_text())["sources"]
        if source["name"] == "bronze"
        for table in source["tables"]
    }


def unfed_lake_sources(
    config: dict[str, Any], declared: set[str]
) -> dict[str, set[str]]:
    unfed: dict[str, set[str]] = {}
    for environment, override in config["environments"].items():
        held = {
            **base_variables(config),
            **override.get("services", {}).get("pipeline", {}).get("variables", {}),
        }
        if held.get("FOZ_JOBS_ENGINE") != "lake":
            continue
        jobs = " ".join(
            held.get(name, "")
            for name in ("FOZ_JOBS_DAILY", "FOZ_JOBS_TODAY", "FOZ_JOBS_QUEUE")
        )
        fed = {table_name(*item.split(":")) for item in jobs.split()}
        allowed = held.get("FOZ_DBT_LAKE_ALLOW_EMPTY", "").split(",")
        missing = declared - fed - {name.strip() for name in allowed}
        if missing:
            unfed[environment] = missing
    return unfed


def test_every_bronze_source_of_a_lake_environment_is_loaded_or_named_empty() -> None:
    assert unfed_lake_sources(manifest(), bronze_sources()) == {}


def test_a_source_no_lake_job_loads_and_no_list_names_is_reported() -> None:
    declared = bronze_sources() | {"acme_weather__stations"}
    assert unfed_lake_sources(manifest(), declared) == {
        "dev": {"acme_weather__stations"}
    }


def test_prod_keeps_the_postgres_engine_and_no_empty_source(empty: Fake) -> None:
    result = empty.run("prod", secrets=SECRETS)
    assert result.returncode == 0, result.stderr
    services = empty.services("prod")
    assert services["pipeline"]["FOZ_JOBS_ENGINE"] == "postgres"
    assert all("FOZ_DBT_LAKE_ALLOW_EMPTY" not in held for held in services.values())


def test_web_holds_only_its_own_variables_and_a_public_domain(empty: Fake) -> None:
    result = empty.run("dev", secrets=SECRETS)
    assert result.returncode == 0, result.stderr
    web = empty.services("dev")["web"]
    assert sorted(web) == sorted(
        [*manifest()["services"]["web"]["variables"], *WEB_SECRETS]
    )
    assert all(web[name] == SAMPLE_VALUE for name in WEB_SECRETS)
    assert web["FOZ_PORTAL_SHOW_SANCTIONS"] == "false"
    assert web["FOZ_PORTAL_INDEXING"] == "false"
    assert web["FOZ_PORTAL_API_URL"].startswith(
        "http://${{api.RAILWAY_PRIVATE_DOMAIN}}"
    )
    assert web["FOZ_PORTAL_SITE_URL"] == "https://${{RAILWAY_PUBLIC_DOMAIN}}"
    assert empty.state["domains"] == {"dev/web": ["dev-web.up.railway.app"]}
    for service in ("api", "pipeline"):
        assert not set(WEB_SECRETS) & set(empty.services("dev")[service])


def test_prod_lets_search_engines_in_and_keeps_sanctions_off(empty: Fake) -> None:
    result = empty.run("prod", secrets=SECRETS)
    assert result.returncode == 0, result.stderr
    web = empty.services("prod")["web"]
    assert web["FOZ_PORTAL_INDEXING"] == "true"
    assert web["FOZ_PORTAL_SHOW_SANCTIONS"] == "false"


def test_existing_domain_is_kept(tmp_path: Path) -> None:
    fake = Fake(
        tmp_path,
        {
            "environments": {
                "dev": {
                    "services": {"Postgres": {}, "Redis": {}, "web": {}},
                    "buckets": ["lake"],
                }
            },
            "domains": {"dev/web": ["web-dev.up.railway.app"]},
        },
    )
    assert fake.run("dev", secrets=SECRETS).returncode == 0
    assert fake.state["domains"] == {"dev/web": ["web-dev.up.railway.app"]}


def test_second_run_changes_nothing(empty: Fake) -> None:
    empty.run("dev", secrets=SECRETS)
    before = len(empty.mutations())
    again = empty.run("dev")
    assert again.returncode == 0, again.stderr
    assert len(empty.mutations()) == before
    assert again.stdout.strip() == "environment dev matches environment.toml"


def test_dry_run_changes_nothing(empty: Fake) -> None:
    result = empty.run("--dry-run", "dev", secrets=SECRETS)
    assert result.returncode == 0, result.stderr
    assert empty.mutations() == []
    assert "would create environment dev" in result.stdout
    assert "would add service pipeline" in result.stdout
    assert "would add a public domain to service web" in result.stdout
    assert "would set secret pipeline FOZ_CGU_API_KEY" in result.stdout
    assert result.stdout.strip().endswith("dry run: nothing changed")
    assert SAMPLE_VALUE not in result.stdout


def test_rename_keeps_the_service_and_its_variables(tmp_path: Path) -> None:
    existing = {"FOZ_CGU_API_KEY": "kept", "FOZ_JOBS_LOOKBACK_DAYS": "3"}
    fake = Fake(
        tmp_path,
        {
            "environments": {
                "dev": {
                    "services": {"Postgres": {}, "Redis": {}, "ingest": existing},
                    "buckets": ["lake"],
                }
            }
        },
    )
    dry = fake.run("--dry-run", "dev")
    assert "would rename service ingest to pipeline" in dry.stdout
    assert "would add service pipeline" not in dry.stdout
    assert "FOZ_CGU_API_KEY" not in dry.stdout + dry.stderr
    result = fake.run("dev", secrets=WEB_SECRETS)
    assert result.returncode == 0, result.stderr
    services = fake.services("dev")
    assert "ingest" not in services
    assert services["pipeline"]["FOZ_CGU_API_KEY"] == "kept"
    assert services["pipeline"]["FOZ_JOBS_LOOKBACK_DAYS"] == "2"
    adds = [
        call for call in fake.calls() if call[:3] == ["add", "--service", "pipeline"]
    ]
    assert adds == []


def test_secret_from_stdin(empty: Fake) -> None:
    result = empty.run(
        "dev",
        "--secrets-stdin",
        stdin="".join(
            f"{name}={value}\n" for name, value in {"OTHER": "x", **SECRETS}.items()
        ),
    )
    assert result.returncode == 0, result.stderr
    assert empty.services("dev")["pipeline"]["FOZ_CGU_API_KEY"] == SAMPLE_VALUE
    web = empty.services("dev")["web"]
    assert all(web[name] == SAMPLE_VALUE for name in WEB_SECRETS)
    assert SAMPLE_VALUE not in result.stdout + result.stderr


def test_stdin_is_ignored_without_the_flag(empty: Fake) -> None:
    result = empty.run("dev", stdin=f"FOZ_CGU_API_KEY={SAMPLE_VALUE}\n")
    assert result.returncode == MISSING_SECRET
    assert "FOZ_CGU_API_KEY" not in empty.services("dev")["pipeline"]


def test_open_stdin_without_the_flag_does_not_hang(empty: Fake) -> None:
    with subprocess.Popen(
        [shutil.which("bash") or "bash", str(SCRIPT), "dev"],
        env=empty.environment(),
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    ) as process:
        try:
            code = process.wait(timeout=60)
        finally:
            process.kill()
    assert code == MISSING_SECRET


def test_missing_secret_applies_the_rest_and_exits_3(empty: Fake) -> None:
    result = empty.run("dev")
    assert result.returncode == MISSING_SECRET
    assert "missing secret pipeline FOZ_CGU_API_KEY" in result.stderr
    assert "missing secret web FOZ_PORTAL_AUTH_PASSWORD_HASH" in result.stderr
    assert empty.services("dev")["api"]["FOZ_API_WORKERS"] == "2"


def test_never_deletes(empty: Fake) -> None:
    empty.run("dev", secrets=SECRETS)
    calls = [" ".join(call) for call in empty.calls()]
    assert not [call for call in calls if "delete" in call.lower()]


def test_plan_limit_stops_the_run(empty: Fake) -> None:
    result = empty.run("dev", secrets=SECRETS, limit=3)
    assert result.returncode != 0
    assert "limit exceeded" in result.stderr


def test_wrong_project_is_refused(tmp_path: Path) -> None:
    fake = Fake(tmp_path, {"environments": {}, "project": "other"})
    result = fake.run("dev")
    assert result.returncode == 1
    assert "not 'fozdata'" in result.stderr
    assert fake.mutations() == []


@pytest.mark.parametrize("args", [(), ("Dev",), ("dev", "prod"), ("--force", "dev")])
def test_usage_errors(empty: Fake, args: tuple[str, ...]) -> None:
    assert empty.run(*args).returncode == USAGE
    assert empty.calls() == []


def test_retired_service_is_stopped_not_deleted(tmp_path: Path) -> None:
    fake = Fake(
        tmp_path,
        {
            "environments": {
                "dev": {
                    "services": {"Postgres": {}, "Redis": {}, "ingest-queue": {}},
                    "buckets": ["lake"],
                }
            },
            "deployments": {"ingest-queue": "SUCCESS"},
            "crons": {"ingest-queue": "15 * * * *"},
        },
    )
    dry = fake.run("--dry-run", "dev", secrets=SECRETS)
    assert "would stop retired service ingest-queue" in dry.stdout
    assert "would clear the cron schedule of retired service" in dry.stdout
    assert fake.mutations() == []
    result = fake.run("dev", secrets=SECRETS)
    assert result.returncode == 0, result.stderr
    assert "ingest-queue" in fake.services("dev")
    assert fake.state["deployments"]["ingest-queue"] == "REMOVED"
    assert fake.state["crons"] == {"ingest-queue": None}
    again = fake.run("dev")
    assert again.returncode == 0, again.stderr
    assert "retired" not in again.stdout
