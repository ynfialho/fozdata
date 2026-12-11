# Playbook: <verb-object, e.g. add-widget>

One sentence on what this playbook produces and when to use it.

Every playbook keeps exactly these five sections, in this order. Steps are
generic: real source or dataset names appear only in examples. The example
below is fictitious (the `acme_weather` source does not exist).

## Params

| Name | Type | Example | Notes |
| --- | --- | --- | --- |
| `source` | snake_case string | `acme_weather` | package lives in `sources/<source>/` |
| `dataset` | snake_case string | `daily_readings` | English, plural noun |
| `partition_kind` | `day` or `month` | `day` | partition key `YYYY-MM-DD` or `YYYY-MM` |

## Preconditions

Commands that must pass before step 1. Stop if any fails.

```sh
git status --porcelain            # empty: clean working tree
scripts/check.sh --fast           # exit 0
test -d sources/<source>          # the source package exists
```

## Steps

Each step names the file it creates or changes and the command that confirms it.

1. Create `sources/<source>/src/lume_source_<source>/<dataset>.py` with the
   dataset class implementing the `Dataset` protocol.
   Confirm: `uv run pyright sources/<source>` exits 0.
2. Record one partition of upstream responses into
   `tests/cassettes/<source>/<dataset>/`.
   Confirm: `ls tests/cassettes/<source>/<dataset>/` lists at least one file.
3. Add `sources/<source>/tests/test_<dataset>.py` covering partitions and fetch
   against the cassette.
   Confirm: `uv run pytest sources/<source>` exits 0.
4. Add the item `source.<source>.<dataset>` to `features/<source>.yaml`.
   Confirm: `lume verify --id source.<source>.<dataset>` exits 0.

Example of step 1 with the fictitious params:
`sources/acme_weather/src/lume_source_acme_weather/daily_readings.py`.

## Proof

What `lume verify` must show, pasted into the PR body.

```text
source.<source>.<dataset>   PASS   min_records>=1  unique[<key>]  not_null[...]
```

## Done when

- [ ] `scripts/check.sh` exits 0.
- [ ] `lume verify --id source.<source>.<dataset>` exits 0 and its summary is in the PR.
- [ ] Only files named in the steps changed (`git diff --stat main...HEAD`).
