# Playbook: add-source

Adds a new data source package under `sources/` that implements the `Source`
contract from `lume_ingest.contract`, registers itself through an entry point,
and ships at least one dataset with cassettes and a feature map item. The core
(ingest runner, lake, bronze, verify) is never changed by this playbook.

Status: draft written before `lume_ingest` and `lume verify` exist (T3). The
first task that runs it (T9) checks every command against the real code and
updates this file in the same PR.

## Params

| Name | Type | Example | Notes |
| --- | --- | --- | --- |
| `source` | snake_case string | `acme_weather` | English; package `lume_source_<source>` |
| `datasets` | list of snake_case strings | `[stations, daily_readings]` | English plural nouns |
| `http.base_url` | URL | `https://api.example.org/v1` | upstream root |
| `http.rate` | float, requests per second | `2.0` | from the upstream terms of use |

The example values are fictitious.

## Preconditions

```sh
git status --porcelain                                  # empty
scripts/check.sh --fast                                 # exit 0
test ! -e sources/<source>                              # source is new
uv run python -c "import lume_ingest.contract"          # contract exists
```

Also confirm, by reading the upstream terms of use, the license, the required
attribution and whether redistribution is allowed. Record them in the PR body.

## Steps

1. Create `sources/<source>/pyproject.toml` declaring package
   `lume_source_<source>`, dependencies on `lume-common`, `lume-http` and
   `lume-ingest`, and the entry point
   `[project.entry-points."lumescope.sources"] <source> = "lume_source_<source>:source"`.
   Confirm: `uv sync` exits 0.
2. Create `sources/<source>/src/lume_source_<source>/__init__.py` exposing
   `source`, a `Source` with `name="<source>"` and an `HttpConfig` built from
   `http.base_url` and `http.rate`.
   Confirm: `uv run python -c "from lume_ingest.registry import load_sources; print([s.name for s in load_sources()])"`
   lists `<source>`.
3. For each item of `datasets`, create
   `sources/<source>/src/lume_source_<source>/<dataset>.py` implementing
   `Dataset` (`fetch` for `ndjson`, or `download` and `parse` for `file`).
   Confirm: `uv run pyright` exits 0.
4. Record upstream responses for one partition per dataset into
   `tests/cassettes/<source>/<dataset>/`.
   Confirm: each directory lists at least one file.
5. Create `sources/<source>/tests/test_<dataset>.py` per dataset, replaying the
   cassettes only (no network).
   Confirm: `uv run pytest sources/<source>` exits 0.
6. Create `features/<source>.yaml` with one `source_dataset` item per dataset
   (`id: source.<source>.<dataset>`, `run` with `--cassette`, `expect` with
   `min_records`, `unique` and `not_null`).
   Confirm: `lume verify --kind source_dataset --id source.<source>.<dataset>`
   exits 0 for each dataset.

## Proof

`lume verify` summary with one PASS line per dataset:

```text
source.<source>.<dataset>   PASS   min_records>=1  unique[<key>]  not_null[...]
```

## Done when

- [ ] `scripts/check.sh` exits 0.
- [ ] `uv run lint-imports` exits 0: the source imports only common, http and the ingest contract.
- [ ] Every dataset passes `lume verify` and the summary is in the PR body.
- [ ] Nothing outside `sources/<source>/`, `tests/cassettes/<source>/`,
      `features/<source>.yaml` and `uv.lock` changed.
