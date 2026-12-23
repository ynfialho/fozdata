# Playbook: add-source

Adds a new data source package under `sources/`. The package implements the
`Source` contract from `foz_ingest.contract`, registers itself through an
entry point, and ships at least one dataset with a cassette and feature map
items. This playbook never changes the core (ingest runner, lake, bronze,
verify). If a step seems to need a core change, stop and report it.

The example values are fictitious: the `acme_weather` source does not exist.

## Params

| Name | Type | Example | Notes |
| --- | --- | --- | --- |
| `source` | snake_case string | `acme_weather` | English; package `foz_source_<source>`, folder `sources/<source>/` |
| `datasets` | list of snake_case strings | `[stations, daily_readings]` | English plural nouns |
| `raw_format` | `ndjson` or `file`, per dataset | `ndjson` | `ndjson`: the dataset implements `fetch`. `file`: it implements `download` and `parse`, and the lake keeps the original file |
| `partition_kind` | `day` or `month`, per dataset | `day` | partition key `YYYY-MM-DD` or `YYYY-MM` |
| `http.base_url` | URL | `https://api.example.org` | common root of every path the source calls |
| `http.rate` | float, requests per second | `0.5` | measured in step 1, never above the upstream terms |
| `http.max_retries` | int | `8` | enough backoff to outlast the upstream 429 penalty (step 1) |
| `auth_env` | env var name or none | `FOZ_ACME_WEATHER_API_KEY` | only when the upstream needs a key |
| `sample_partition` | partition key | `2026-11-01` | one real, past partition, recorded as the cassette |

## Preconditions

Commands that must pass before step 1. Stop if any fails.

```sh
git status --porcelain                                  # empty
scripts/check.sh --fast                                 # exit 0
test ! -e sources/<source>                              # the source is new
uv run python -c "import foz_ingest.contract"          # the contract exists
docker compose up -d --wait postgres minio              # lake and bronze for step 11
```

Read the upstream terms of use and record the license, the required
attribution and whether redistribution is allowed. They go in the PR body.

## Steps

Each step names the file it creates or changes and the command that confirms it.

1. **Learn the upstream before coding.** Nothing is created yet. Write the
   answers in the PR body:
   - Endpoints, parameter names, date formats and the maximum page size, from
     the OpenAPI document (try `<base_url>/v3/api-docs`) or the manual.
   - Whether a filter by **update date** exists. If it does, partition by
     update day: a record changed later moves to the partition of that day,
     so walking each day once yields the latest state and needs
     `lookback_days = 0`. Without one, see the `lookback_days` rule in step 5.
   - What an empty result looks like. HTTP 204 with an empty body breaks
     `HttpClient.get_json`; step 4 handles it.
   - The real rate limit. Probe it with about 40 requests at 1 req/s, then at
     0.5 req/s, after a minute of quiet. Note the first 429, whether it has a
     `Retry-After`, and how long the penalty lasts. Set `http.rate` to the
     fastest pace that held for 40 requests, and `http.max_retries` so the
     backoff (1, 2, 4, 8, 16, 32, 60, 60 s ...) outlasts the penalty.
   - The volume of one partition. It decides whether the cassette needs a
     quiet `sample_partition` (a Sunday) or a reduced sample (step 8).

   Confirm: the PR body draft answers every point above.

2. Create `sources/<source>/pyproject.toml` with project
   `foz-source-<source>` (hyphens), the hatch wheel
   `packages = ["src/foz_source_<source>"]`, and the entry point:

   ```toml
   [project.entry-points."fozdata.sources"]
   <source> = "foz_source_<source>:source"
   ```

   Runtime `dependencies` are exactly what `src` imports: `foz-ingest` always,
   `foz-http` when `api.py` imports it, `pydantic>=2.9` for `SecretStr`, and
   `pydantic-settings>=2.6` with `auth_env` (step 4). Workspace packages are
   `{ workspace = true }` under `[tool.uv.sources]`.

   Test-only imports go in a `test` group, never in runtime dependencies:
   `pytest>=8.3`, `respx>=0.21`, `vcrpy>=7.0`, and `foz-common` or `foz-http`
   when the tests import them. Copy the tables the existing sources use:

   ```toml
   [dependency-groups]
   test = [
       "pytest>=8.3",
       "respx>=0.21",
       "vcrpy>=7.0",
   ]

   [tool.deptry]
   known_first_party = ["foz_source_<source>"]

   [tool.deptry.per_rule_ignores]
   DEP002 = ["vcrpy"]
   ```

   `vcrpy` is loaded with `importlib` in `conftest.py` (step 9), which deptry
   cannot see, so its DEP002 entry stays. Add `"foz-http"` or `"foz-common"`
   to `test` only when the tests import them.
   Add an empty `sources/<source>/src/foz_source_<source>/py.typed`.
   Confirm: `test -f sources/<source>/pyproject.toml`.

3. Wire the package into the workspace and the import contracts:
   - Root `pyproject.toml`: add `"foz-source-<source>"` to
     `[project] dependencies` and `foz-source-<source> = { workspace = true }`
     to `[tool.uv.sources]`. Then run `uv lock` and `uv sync`, so `uv.lock`
     changes too (`scripts/check.sh` runs with `UV_LOCKED=1`).
   - `.importlinter`: add `foz_source_<source>` to `root_packages` and to
     every list that already names a `foz_source_*` package
     (`source_modules`, `forbidden_modules`, `modules`, `ignore_imports`).
     If a test says a pending contract is due, follow its message.

   Confirm: `uv run pytest tests/test_rules -q` and `uv run lint-imports`
   exit 0.

4. Create `sources/<source>/src/foz_source_<source>/api.py` with the
   `HttpConfig` from `http.base_url`, `http.rate` and `http.max_retries`, and
   the helpers the datasets share (pagination walk, date formatting). Rules:
   - Read pages with `http.get_stream(...)` and `json.loads` the joined bytes
     when the upstream can answer with an empty body; treat empty as no
     records. Otherwise `http.get_json` is fine.
   - Raise a source-specific `ValueError` subclass when a response lacks a
     documented field. Never skip a malformed page silently.
   - With `auth_env`: read the key with a `pydantic-settings` class in the
     source package (the env var name as the field alias, `SecretStr` type),
     pass it in `HttpConfig.headers` or `query_params`, and add the variable
     with an empty value to `.env.example`.
   - Only `foz_common`, `foz_http` and `foz_ingest.contract` may be
     imported. Never `foz_lake`, `foz_ingest.runner`, `httpx` or another
     source.

   Confirm: `uv run pyright sources/<source>` exits 0.

5. For each item of `datasets`, create
   `sources/<source>/src/foz_source_<source>/<dataset>.py`: a frozen
   dataclass with `name`, `schema_version = 1`, `raw_format`,
   `depends_on = ()`, `lookback_days`, `http_config = None` and the methods
   of `Dataset`. The methods it does not use raise `NotImplementedError`.
   - `partitions(since, until, today=None)` returns one
     `Partition(<source>, <dataset>, key)` per day or month of the inclusive
     range. `today` is the core's clock: never read the system date in a
     source. With `today`, return only what can be fetched on that day (a
     snapshot of the current state only on `today` itself, so a past range
     returns nothing; a month only up to `today`'s month). Without it
     (`foz load` reading the lake), return every partition the range covers.
   - `fetch` (ndjson) yields the **raw upstream records**, unchanged: bronze
     stores the payload as is, and only silver (dbt) knows the shape. Drop
     repeats of the natural key inside a partition.
   - Offset pages over a filter that records can leave (such as an update
     date) shift mid-walk and skip or repeat a record. Restart the walk, a
     bounded number of times and then raise, when the reported total
     changes, a later page is empty or short, a key repeats within the walk,
     or the records read differ from the total.
   - When partitions follow an update date, `partitions` must stop at the
     day before `today` (the core reads it in the source's `timezone`): later
     updates of an open day would stay in it unread, and on closed days
     records can only leave the filter, which the checks above catch. Tests
     pass `today` explicitly.
   - `download` (file) yields the original bytes in chunks of about 1 MiB or
     less; the runner streams them to the lake in multipart parts, so never
     join them. `parse` reads them back into records from a seekable stream
     (the core spools the lake object to a bounded temporary file), so
     `zipfile` and `seek` work, but read row by row instead of `raw.read()`.
   - `lookback_days` is `0` unless the upstream has no update-date filter
     and rectifications matter. With `N > 0`, the runner redoes the N days
     before `today` on every run. Under `--cassette`, `today` is the
     cassette's `recorded_on` and lookback partitions without a cassette are
     skipped, so the feature map item still passes with one recorded
     partition.
   - Never keep fields that identify a person (CPF and the like). The
     semgrep rules reject any identifier or key named after CPF in code and
     YAML.

   Confirm: `uv run pyright sources/<source>` exits 0.

6. Create `sources/<source>/src/foz_source_<source>/__init__.py` exposing
   `source`: a frozen dataclass instance with `name="<source>"`, the
   `http_config` from step 4, the tuple of datasets and `timezone`, the IANA
   zone the upstream's dates are written in (such as `"America/Sao_Paulo"`;
   `None` falls back to `FOZ_TIMEZONE`).
   Confirm: `uv run python -c "from foz_ingest.registry import load_sources; print(sorted(load_sources()))"`
   lists `<source>`.

7. Record the cassette of `sample_partition` for each dataset with the
   dataset's own code and the real `HttpClient`, so replay sends exactly the
   same requests. Save this script outside the repo (the scratchpad) and run
   it with `uv run python <script> <dataset> <sample_partition> tests/cassettes/<source>/<dataset>/<sample_partition>.yaml`:

   ```python
   import sys
   from datetime import datetime
   from zoneinfo import ZoneInfo

   import vcr
   from foz_common.types import Partition
   from foz_http import HttpClient
   from foz_source_acme_weather import source

   name, key, path = sys.argv[1:4]
   KEEP = {"content-type"}
   SECRET_HEADERS = ["authorization", "x-api-key"]


   def keep(response):
       if response["status"]["code"] >= 300:
           return None
       response["headers"] = {
           k: v for k, v in response["headers"].items() if k.lower() in KEEP
       }
       return response


   recorder = vcr.VCR(
       record_mode="all",
       decode_compressed_response=True,
       before_record_response=keep,
       filter_headers=[(h, "REDACTED") for h in SECRET_HEADERS],
       filter_query_parameters=[("api_key", "REDACTED")],
   )
   dataset = next(d for d in source.datasets if d.name == name)
   partition = Partition(source.name, name, key)
   with recorder.use_cassette(path), HttpClient(source.http_config) as http:
       if dataset.raw_format == "file":
           size = sum(len(chunk) for chunk in dataset.download(partition, http))
       else:
           size = sum(1 for _ in dataset.fetch(partition, http, None))
   zone = ZoneInfo(source.timezone or "America/Sao_Paulo")
   today = datetime.now(zone).date()
   with open(path, "a", encoding="utf-8") as cassette:
       cassette.write(f"recorded_on: {today.isoformat()}\n")
   print(size)
   ```

   The script appends the day of the recording, in the source's declared
   timezone (the fallback must match `FOZ_TIMEZONE`), as the top-level
   `recorded_on` key.

   `--cassette` replays with `today` set to the `recorded_on` of the
   cassettes in the range, so `partitions` sees the same day the recording
   did; a cassette without it, or a range whose cassettes disagree, is
   refused. `--today YYYY-MM-DD` overrides it.

   The example imports the fictitious `foz_source_acme_weather`; use
   `foz_source_<source>`. Dropping non-2xx responses keeps 429 retries out
   of the cassette: replay would otherwise sleep through them.
   Confirm, for each cassette:
   - `grep -c "code: 429" <cassette>` prints 0.
   - `grep -ci cpf <cassette>` prints 0.
   - `grep -ci set-cookie <cassette>` prints 0, and no secret value appears.
   - The size is under about 1 MB (`ls -la`).
   - `grep -c "^recorded_on: " <cassette>` prints 1.

8. If the partition is too large, prefer a quieter real `sample_partition`
   that still crosses a page boundary. For file datasets, replace the
   recorded body with an original-format file holding at most 1,000 rows cut
   from the real one, same encoding and layout. Write how you reduced it in
   the PR body.
   Confirm: the step 7 checks still pass.

9. Create `sources/<source>/tests/conftest.py` and one
   `sources/<source>/tests/test_<dataset>.py` per dataset, plus
   `test_api.py` for the helpers. Tests run with the network blocked:
   - Build `HttpClient(source.http_config, sleep=no_sleep)` so the rate
     limiter never sleeps, and replay the cassette with
     `vcr.VCR(record_mode="none").use_cassette(...)`
     (`vcr = importlib.import_module("vcr")`, as in `foz_http` tests).
   - Cover: the source loads through `load_sources()`, `partitions`, `fetch`
     or `parse` on the cassette (record count, unique natural key, a page
     boundary crossed), and with `respx_mock` the empty body, every
     malformed payload error and the dedup.
   - Do not import `httpx` (use `respx.MockResponse`) and do not write the
     string CPF: semgrep scans tests too.

   Confirm: `uv run pytest sources/<source> -q` exits 0 and
   `scripts/check.sh` exits 0 (its deptry step covers the source).

10. Create `features/<source>.yaml` with, per dataset, a `source_dataset`
    item `source.<source>.<dataset>` running
    `foz ingest <source> <dataset> --since <sample_partition> --until <sample_partition> --cassette`
    and a `bronze_table` item `bronze.<source>.<dataset>` running that
    ingest and then `foz load` for the same range. `expect` uses top-level
    keys of the raw records: `min_records` = the recorded count, `unique` =
    the natural key, `not_null` = the key plus the fields silver relies on.
    Confirm: `uv run python -c "from pathlib import Path; from foz_cli.verify.loader import load_maps; load_maps([Path('features/<source>.yaml')])"`
    exits 0.

11. Run the acceptance commands with the lake and Postgres up:

    ```sh
    set -a; . ./.env.example; set +a
    uv run foz ingest <source> <dataset> --since <sample_partition> --until <sample_partition> --cassette
    uv run foz load <source> <dataset> --since <sample_partition> --until <sample_partition>
    uv run foz verify --id source.<source>.<dataset>
    uv run foz verify --id bronze.<source>.<dataset>
    ```

    Replay obeys `http.rate`, so a cassette of N requests takes about
    N / rate seconds.
    Confirm: each command exits 0 and the ingest line says `"status": "complete"`.

12. Give each dataset its bronze source on the lake: a table
    `<source>__<dataset>` with `meta.lake_path` in `transform/models/sources.yml`,
    and, in `deploy/railway/environment.toml`, for every environment whose
    `FOZ_JOBS_ENGINE` is `lake`, either `<source>:<dataset>` in a job list
    (`FOZ_JOBS_DAILY`, `FOZ_JOBS_TODAY` or `FOZ_JOBS_QUEUE`) or
    `<source>__<dataset>` in `FOZ_DBT_LAKE_ALLOW_EMPTY`. Otherwise the lake
    transform of that environment fails for the empty source.
    Confirm: `uv run pytest tests/test_provision.py -q` exits 0.
    After the merge, before the next daily run, apply the manifest change to each
    lake environment: wait for the deploy, run `provision.sh`, then redeploy
    `pipeline`, in the order of
    [Engine per environment](../../deploy/README.md#engine-per-environment).

## Proof

The `foz verify` summary, with one PASS line per item, pasted into the PR body:

```text
PASS   source.<source>.<dataset>  source_dataset
PASS   bronze.<source>.<dataset>  bronze_table
```

Add the ingest and load JSON lines from step 11 and the step 1 findings.

## Done when

- [ ] `scripts/check.sh` exits 0.
- [ ] `uv run lint-imports` exits 0: the source imports only common, http and the ingest contract.
- [ ] Every `foz verify --id` of step 11 exits 0 and its summary is in the PR body.
- [ ] Only these paths changed (`git diff --stat main...HEAD`):
      `sources/<source>/`, `tests/cassettes/<source>/`, `features/<source>.yaml`,
      root `pyproject.toml`, `uv.lock`, `.importlinter`,
      `transform/models/sources.yml`, `deploy/railway/environment.toml`, and
      `.env.example` when `auth_env` is set.
