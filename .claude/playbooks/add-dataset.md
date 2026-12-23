# Playbook: add-dataset

Adds one dataset to a source that already exists in `sources/`. The dataset
implements the `Dataset` contract from `foz_ingest.contract`, ships a
cassette, tests and feature map items, and never changes the core (ingest
runner, lake, bronze, verify). If a step seems to need a core change, stop and
report it. Run it once per dataset, one commit each.

The example values are fictitious: the `acme_weather` source does not exist.

## Params

| Name | Type | Example | Notes |
| --- | --- | --- | --- |
| `source` | snake_case string | `acme_weather` | an existing package `foz_source_<source>` in `sources/<source>/` |
| `dataset` | snake_case string | `forecasts` | English plural noun, new in this source |
| `partition_kind` | `day` or `month` | `day` | partition key `YYYY-MM-DD` or `YYYY-MM` |
| `listing` | `own` or `per_parent` | `per_parent` | `own`: the upstream lists the records by date. `per_parent`: one request, or a walk, per record of an upstream dataset of the same source |
| `parent` | snake_case string, only for `per_parent` | `stations` | dataset whose partition with the same key is read through the upstream reader |
| `sample_partition` | partition key | `2026-11-01` | one real, past partition, recorded as the cassette; for `per_parent` it must have a cassette and a complete lake partition of `parent` |

## Preconditions

Commands that must pass before step 1. Stop if any fails.

```sh
git status --porcelain                                  # empty
scripts/check.sh --fast                                 # exit 0
test -d sources/<source>                                # the source exists
test ! -e sources/<source>/src/foz_source_<source>/<dataset>.py   # the dataset is new
test -f tests/cassettes/<source>/<parent>/<sample_partition>.yaml  # per_parent only
docker compose up -d --wait postgres minio              # lake and bronze for step 10
```

## Steps

Each step names the file it creates or changes and the command that confirms it.

1. **Learn the upstream before coding.** Nothing is created yet. Write the
   answers in the PR body:
   - The endpoint, parameters, date format, maximum page size and response
     shape, from the upstream OpenAPI document or manual.
   - For `own`: whether a filter by **update date** exists. If it does,
     partition by update day, as in the source's other datasets. For
     `per_parent`: the parent fields that address a record in the path (ids,
     year, sequence) and how many requests one partition needs.
   - What an empty result looks like (HTTP 204, empty array, empty page).
   - Which fields identify a person (a natural person as supplier or party).
     Those fields are nulled in step 3.
   - The volume of one partition, which decides whether the cassette needs a
     quiet `sample_partition`.

   Confirm: the PR body draft answers every point above.

2. Read the source's `api.py` and its datasets. Reuse their helpers (HTTP
   settings, page walk, date formatting, clock for closed days). Add to
   `sources/<source>/src/foz_source_<source>/api.py` only what the new
   dataset needs and no existing dataset has. Keep every existing signature
   working.
   Confirm: `uv run pytest sources/<source> -q` still exits 0.

3. Create `sources/<source>/src/foz_source_<source>/<dataset>.py`: a frozen
   dataclass with `name`, `schema_version = 1`, `raw_format = "ndjson"`,
   `depends_on`, `lookback_days = 0`, `http_config = None` and the methods of
   `Dataset`; the methods it does not use raise `NotImplementedError`.
   - `partitions(since, until)` returns one partition per day or month. For
     update-day partitions it stops at the last closed day, with an injected
     clock for tests.
   - `own`: `depends_on = ()` and `fetch` walks the upstream listing.
   - `per_parent`: `depends_on = (<parent>,)` and `fetch` iterates
     `upstream.records("<parent>", partition.key)`, so it reads the parent from
     the lake and never calls the parent's listing. It never imports the lake.
     A parent record that does not carry its own address is parsed into the
     path parts, and a malformed one raises a source `ValueError`.
   - Yield the **raw upstream records**. A record may gain the key of its
     parent only when the payload does not carry it, because bronze stores the
     payload as is.
   - Drop repeats of the natural key within the partition.
   - Set to null the identifier and name of every party that is a natural
     person, before the record is yielded. Never keep a CPF field. The
     semgrep rules reject any identifier or key named after CPF in code and
     YAML.
   - `lookback_days` stays `0` (cassette runs cannot redo days without a
     cassette).

   Confirm: `uv run pyright sources/<source>` exits 0.

4. Add the dataset to the `datasets` tuple of `source` in
   `sources/<source>/src/foz_source_<source>/__init__.py`.
   Confirm: `uv run python -c "from foz_ingest.registry import load_sources; print([d.name for d in load_sources()['<source>'].datasets])"`
   lists `<dataset>`.

5. Record the cassette of `sample_partition` into
   `tests/cassettes/<source>/<dataset>/<sample_partition>.yaml` with the
   dataset's own code and the real `HttpClient`, so replay sends exactly the
   same requests. Use the recording script of the `add-source` playbook
   (step 7), saved outside the repo, with these changes: for `per_parent`,
   pass an `upstream` object whose `records` yields the parent's records, read
   from the parent's cassette or from a file written by the parent's own
   recording; and apply the step 3 masking to every response body in
   `before_record_response`, so no personal identifier reaches the cassette.
   Keep only the `content-type` header and drop non-2xx responses.
   Confirm, for the cassette:
   - `grep -c "code: 429" <cassette>` prints 0.
   - `grep -ci cpf <cassette>` prints 0 and no personal identifier appears.
   - `grep -ci set-cookie <cassette>` prints 0.
   - The size is under about 1 MB per day (`ls -la`); otherwise follow the
     reduction rules of `add-source` step 8.

6. Add `sources/<source>/tests/test_<dataset>.py` (and cases in
   `test_api.py` for new helpers). Tests run with the network blocked: replay
   the cassette with `vcr.VCR(record_mode="none")`, build the upstream with a
   small fake class, and use `respx_mock` for the rest. Cover: `partitions`
   and the closed-day limit, `fetch` on the cassette (record count, unique
   natural key), the empty body, a malformed payload, the dedup, the masking
   of a natural person, and for `per_parent` the parent being read only through
   the upstream reader. Do not import `httpx` and do not write the string CPF.
   If the code adds an import of a third-party package, declare it in the
   source's `pyproject.toml` first: runtime `dependencies` when `src` imports
   it, the `test` group when only tests do. Then run `uv lock` and `uv sync`,
   so `uv.lock` changes too (`scripts/check.sh` runs with `UV_LOCKED=1`).
   Confirm: `uv run pytest sources/<source> -q` exits 0.

7. Add the items to `features/<source>.yaml`: a `source_dataset` item
   `source.<source>.<dataset>` running
   `foz ingest <source> <dataset> --since <sample_partition> --until <sample_partition> --cassette`
   and, when the source's other datasets have one, a `bronze_table` item
   `bronze.<source>.<dataset>`. `expect` uses top-level keys of the raw
   records: `min_records` = the recorded count, `unique` = the natural key
   (a list of fields when it is composite), `not_null` = the keys silver
   relies on, never a field step 3 can null. Place a `per_parent` item after
   the parent's item: `foz verify` runs items in file order, and the ingest
   is blocked until the parent partition is complete in the lake.
   Confirm: `uv run python -c "from pathlib import Path; from foz_cli.verify.loader import load_maps; load_maps([Path('features/<source>.yaml')])"`
   exits 0.

8. Run the acceptance commands with the lake and Postgres up:

   ```sh
   set -a; . ./.env.example; set +a
   uv run foz verify --kind source_dataset
   ```

   Replay obeys the source's request rate, so a cassette of N requests takes
   about N / rate seconds.
   Confirm: every `source.<source>.*` item is PASS.

9. Give the dataset its bronze source on the lake: a table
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

10. Run `scripts/check.sh` and commit the dataset alone: its module, tests,
   cassette, feature map items, the helpers it added and `uv.lock` when a
   dependency changed, and the two files of step 9.
   Confirm: `scripts/check.sh` exits 0 and `git diff --stat HEAD~1` lists only
   files under `sources/<source>/`, `tests/cassettes/<source>/`,
   `features/<source>.yaml`, `transform/models/sources.yml`,
   `deploy/railway/environment.toml`, and `uv.lock` when it changed.

## Proof

The `foz verify` summary, one PASS line per item, pasted into the PR body:

```text
PASS   source.<source>.<dataset>  source_dataset
```

Add the step 1 findings and, for each cassette, its request count and size.

## Done when

- [ ] `scripts/check.sh` exits 0.
- [ ] `uv run lint-imports` exits 0: the source imports only common, http and the ingest contract.
- [ ] `scripts/check.sh` exits 0, including its deptry step. A new import of a third-party package goes in the source's runtime `dependencies` when `src` uses it, or in its `test` group when only tests use it.
- [ ] `foz verify --kind source_dataset` exits 0 and its summary is in the PR body.
- [ ] Only these paths changed (`git diff --stat main...HEAD`):
      `sources/<source>/`, `tests/cassettes/<source>/`, `features/<source>.yaml`,
      `transform/models/sources.yml`, `deploy/railway/environment.toml`,
      `uv.lock` when a dependency changed, and this playbook when the task also
      writes it. Nothing under `packages/`.
