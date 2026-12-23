# Playbook: expose-gold-dataset

Makes a gold table available through the API: the sync route
`/v1/datasets/<dataset>`, the company lookup `/v1/companies/{cnpj}/<dataset>`
when the dataset has a CNPJ entity key, its OpenAPI schemas and a feature map
item. No API code is written: the routes, query builder and documentation
read the registry entry. If a step seems to need a change in `foz_api`, stop
and report it.

The example values are fictitious: the `acme_readings` dataset does not exist.

## Params

| Name | Type | Example | Notes |
| --- | --- | --- | --- |
| `dataset` | snake_case string | `acme_readings` | the gold table is `gold.<dataset>`, built by a dbt model of the same name |
| `primary_key` | list of columns | `[reading_id]` | unique per live row |
| `filters` | list of columns | `[station_cnpj, uf, read_at]` | only these can filter; each must be in `fields` |
| `min_plan` | `free`, `essential`, `pro` or `scale` | `essential` | the lowest plan that may call the routes; lower plans get a 403 |
| `entity_cnpj_columns` | list of columns, may be empty | `[station_cnpj]` | columns holding a CNPJ; they become the company lookup |
| `license`, `attribution`, `redistributable` | text, text, boolean | `"CC BY 4.0"`, `"Fonte: Acme"`, `false` | from the source terms; `false` until the licence is confirmed, so no export or snapshot includes it |

## Preconditions

Commands that must pass before step 1. Stop if any fails.

```sh
git status --porcelain                                  # empty
scripts/check.sh --fast                                 # exit 0
test -f transform/models/gold/<dataset>.sql             # the gold model exists
grep -q "row_id" transform/models/gold/<dataset>.sql || grep -q gold_rows transform/models/gold/<dataset>.sql   # it uses gold_rows
test -z "$(grep -n 'name: <dataset>$' packages/foz_datasets/src/foz_datasets/registry.yaml)"  # not registered yet
docker compose up -d --wait postgres valkey minio       # for the tests and `foz verify`
```

## Steps

Each step names the file it changes and the command that confirms it.

1. Add the entry to `packages/foz_datasets/src/foz_datasets/registry.yaml`
   (name, table, primary_key, entity_keys, filters, fields, min_plan, sources,
   license, attribution, redistributable). `fields` lists every column a
   client may see, origin columns (`source_name`, `source_record_id`,
   `run_id`) included, and never `row_id`, `updated_at` or `deleted_at`: sync
   adds those itself.
   Confirm: `uv run pytest packages/foz_datasets -q` exits 0.
2. Make sure the dbt model indexes `(updated_at, row_id)` and the filter
   columns, then build gold:
   `uv run foz transform`.
   Confirm: `uv run foz transform` exits 0.
3. Regenerate the OpenAPI document:
   `uv run python -m foz_api.http.server api/openapi.json`.
   Confirm: `uv run python -m foz_api.http.server api/openapi.json --check` exits 0.
4. Add the item `api.datasets.<dataset>` to `features/api.yaml`, with
   `schema: <dataset>` and `min_records: 1`.
   Confirm: `uv run foz verify --id api.datasets.<dataset>` exits 0.
5. Walk the dataset by cursor once, as a client would:
   `GET /v1/datasets/<dataset>?limit=1000`, then `&cursor=<next_cursor>` until
   `has_more` is false. Every row has `updated_at`, `row_id` and `deleted_at`.
   Confirm: `uv run pytest packages/foz_api -q` exits 0.
6. After the merge, on each lake environment (`FOZ_JOBS_ENGINE=lake`), create
   the gold table before its first publish with
   `foz transform --select +<dataset>`, following
   [A new dataset on a lake environment](../../deploy/README.md#the-pipeline).
   Confirm: the command exits 0 against that environment's database.

Example of step 4 with the fictitious params:

```yaml
- id: api.datasets.acme_readings
  kind: api_route
  request: GET /v1/datasets/acme_readings?limit=10
  expect: {status: 200, max_ms: 300, schema: acme_readings, min_records: 1}
```

## Proof

What `foz verify` must show, pasted into the PR body.

```text
api.datasets.<dataset>   PASS
```

## Done when

- [ ] `scripts/check.sh` exits 0.
- [ ] `foz verify --id api.datasets.<dataset>` exits 0 and its summary is in the PR.
- [ ] `api/openapi.json` has `<Name>Record` and `<Name>Page` for the dataset.
- [ ] Only files named in the steps changed (`git diff --stat main...HEAD`).
