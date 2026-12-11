# Playbook: add-seo-page

Adds a public, server-rendered SEO page to the portal (`web/`), fed only by the
API, with its feature map item and a screenshot. The page text is Portuguese;
code, identifiers and this file are English. The example values are
fictitious: the `acme_readings` dataset and the `estacao` route do not exist.

## Params

| Name | Type | Example | Notes |
| --- | --- | --- | --- |
| `route` | URL segment in Portuguese | `estacao` | the page is `/<route>/[cnpj]`; folder `web/src/app/<route>/[cnpj]/` |
| `role` | snake_case key | `station` | the role the company plays in the dataset; names the entry in `ROLES` of `web/src/lib/profile.ts` |
| `dataset` | registry dataset name | `acme_readings` | read through `GET /v1/companies/{cnpj}/<dataset>`; must have a CNPJ `entity_keys` entry |
| `sample_keys` | list of sample names | `[station_cnpj]` | CNPJs that exist in the gold tables built from the cassettes; added to `features/samples.yaml` |

## Preconditions

Commands that must pass before step 1. Stop if any fails.

```sh
git status --porcelain                                   # empty
scripts/check.sh --fast                                  # exit 0
pnpm --dir web install --frozen-lockfile                 # exit 0
pnpm --dir web build                                     # exit 0
grep -q "name: <dataset>$" packages/lume_datasets/src/lume_datasets/registry.yaml   # the dataset is registered
docker compose up -d --wait postgres valkey minio        # for `lume verify`
```

The gold tables must hold the sample CNPJs: build them from the cassettes as
`.github/workflows/ci.yml` does, then pick the CNPJs from `gold.company`.

## Steps

Each step names the file it creates or changes and the command that confirms it.
The page may read only the API: never import anything outside `web/` (ESLint
forbids it) and never call a database, the lake or a source. If the numbers the
page needs cannot be computed from the existing routes, stop and report; do not
add an API route in this task.

1. Add the dataset's row type and a lookup function to `web/src/lib/api.ts`.
   Fields come from the registry entry, as the API returns them (decimals are
   strings, timestamps ISO 8601).
   Confirm: `pnpm --dir web exec tsc --noEmit` exits 0.
2. Add the role to `ROLES` in `web/src/lib/profile.ts`: verb, labels, the
   counterpart column and the filter column. Put any new aggregation in
   `web/src/lib/summary.ts` with a case in `web/src/lib/summary.test.ts`.
   Confirm: `pnpm --dir web test` exits 0.
3. Create `web/src/app/<route>/[cnpj]/page.tsx` with `revalidate = 86_400`,
   `generateStaticParams` returning `[]`, `generateMetadata` and the page,
   following an existing route. `title` and `description` must carry the main
   number. A CNPJ the API does not know must call `notFound()`.
   Confirm: `pnpm --dir web build` exits 0.
4. Gate server-only or unconfirmed-licence data behind a flag read in
   `web/src/lib/config.ts`, off by default; `lume verify` turns it on in
   `packages/lume_cli/src/lume_cli/verify/web_site.py`.
   Confirm: `pnpm --dir web lint` exits 0.
5. Add the sample CNPJs to `features/samples.yaml` and the items to
   `features/web.yaml`: status 200, `contains`, `title_contains`,
   `description_contains` and `screenshot: true`, plus one unknown CNPJ with
   status 404.
   Confirm: `uv run lume verify --kind page` exits 0.
6. Run Lighthouse on the page (portal started as `web_site.py` does) and keep
   the SEO score at 90 or above.
   Confirm: `npx lighthouse <url> --only-categories=seo --chrome-flags="--headless=new" --output=json --output-path=lh.json`
   and read `categories.seo.score` >= 0.9.

Example of step 5 with the fictitious params:

```yaml
- id: web.station_profile
  kind: page
  url: /estacao/{sample.station_cnpj}
  expect:
    status: 200
    contains: ["mediu"]
    title_contains: ["mediu"]
    description_contains: ["mediu"]
    screenshot: true
```

## Proof

What `lume verify` must show, pasted into the PR body, with the screenshot
paths under `.verify/screens/` and the Lighthouse SEO score.

```text
web.<page>   PASS   page
```

## Done when

- [ ] `scripts/check.sh` exits 0.
- [ ] `pnpm --dir web build` and `pnpm --dir web lint` exit 0.
- [ ] `lume verify --kind page` exits 0 and its summary is in the PR.
- [ ] Lighthouse SEO is at least 90 for the page.
- [ ] Only files named in the steps changed (`git diff --stat main...HEAD`).
