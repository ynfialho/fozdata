# Deploying Lumescope on Railway

The API and the scheduled jobs run on Railway in the `lumescope` project. It has
two environments: `dev`, which gets every merge to `main`, and `prod`, which only
changes through a manual promotion. The Next.js portal (`web/`) is not deployed
from here.

## Layout

| Service        | Kind      | Image             | Schedule (UTC)   | What it runs |
| -------------- | --------- | ----------------- | ---------------- | ------------ |
| `api`          | web       | `Dockerfile.api`  | always on        | `uvicorn lume_api.http.health:create_served_app`; health check `GET /healthz` |
| `ingest`       | cron      | `Dockerfile.jobs` | `0 9 * * *`      | `lume ingest` for each `source:dataset` in `LUME_JOBS_DAILY`, from `LUME_JOBS_LOOKBACK_DAYS` days ago to yesterday |
| `ingest-queue` | cron      | `Dockerfile.jobs` | `15 * * * *`     | `lume ingest`, day by day from `LUME_JOBS_QUEUE_SINCE` to yesterday, for each `source:dataset` in `LUME_JOBS_QUEUE`; `lume load` for each day that run completed |
| `load`         | cron      | `Dockerfile.jobs` | `0 11 * * *`     | `lume load` over the `ingest` window for every `source:dataset` in `LUME_JOBS_DAILY` and `LUME_JOBS_QUEUE` |
| `transform`    | cron      | `Dockerfile.jobs` | `0 12 * * *`     | `lume transform` |
| `snapshot`     | cron      | `Dockerfile.jobs` | `0 13 * * *`     | `lume snapshot <dataset> --delta` for every dataset marked `redistributable: true` |
| `Postgres`     | database  | Railway template  |                  | bronze, silver, gold and `billing` |
| `Redis`        | database  | Railway template  |                  | rate limits, metering counters and the export queue (Valkey-compatible) |
| `lake`         | bucket    | Railway bucket    |                  | the lake, snapshots and exports |

Each service's build and deploy settings live in
`deploy/railway/<service>/railway.toml`. The folder name is the Railway service
name. Railway no longer reads these files from a service setting, so the deploy
workflow applies them with `railway environment edit` before every deploy.

The `ingest-queue` service is for datasets that cannot keep up with one day per
day, such as PNCP items and awards. Railway skips a cron run while the previous
run is still active, and the runner skips partitions that are already complete.
Together, they make the service a continuous queue that may run days behind.
The queue stops at the first failed or blocked day, and the next run retries it.
The queue loads only the days its own run completed. A load replaces the
partition's rows, so reloading every earlier day would keep growing and would
churn rows for sync clients. The daily `load` job also loads the queue's
datasets over the `LUME_JOBS_LOOKBACK_DAYS` window. That recovers a day whose
queue load failed within a day, if the day is still in the window. For an older
day, run `lume load <source> <dataset> --since <day>` by hand.

Each partition has one writer. `pncp:procurements` belongs to `LUME_JOBS_DAILY`
only, never to `LUME_JOBS_QUEUE`. When two processes claim the same partition,
either one of them fails or one repeats the other's work. If a procurements day fails and falls out of
the `LUME_JOBS_LOOKBACK_DAYS` window, the queue reports items for that day as
`blocked` and stops there. Re-run that day by hand:

```sh
lume ingest pncp procurements --since <day>
lume load pncp procurements --since <day>
```

Snapshots and exports only include datasets with `redistributable: true` in
`packages/lume_datasets/src/lume_datasets/registry.yaml`. While no dataset has
that flag, the `snapshot` job logs that it wrote nothing. A dataset that fails
does not stop the others, but the job then exits non-zero.

## Variables

Variables are set in Railway only, never in the repository. `.env.example` lists
every name. Connections are references to other services, so a rotated
credential reaches every service on its next deploy:

```sh
railway variable set --environment dev --service api --skip-deploys \
  'LUME_DATABASE_URL=${{Postgres.DATABASE_URL}}' \
  'LUME_VALKEY_URL=${{Redis.REDIS_URL}}' \
  'LUME_LAKE_ENDPOINT_URL=${{lake.ENDPOINT}}' \
  'LUME_LAKE_BUCKET=${{lake.BUCKET}}' \
  'LUME_LAKE_ACCESS_KEY=${{lake.ACCESS_KEY_ID}}' \
  'LUME_LAKE_SECRET_KEY=${{lake.SECRET_ACCESS_KEY}}' \
  'LUME_LAKE_REGION=auto' \
  'LUME_TIMEZONE=America/Sao_Paulo'
```

Every job service gets the same connection variables. `ingest` also gets
`LUME_JOBS_DAILY`, `LUME_JOBS_LOOKBACK_DAYS` and `LUME_CGU_API_KEY`. `load` covers
both lists over the same window, so it references the values `ingest` and
`ingest-queue` hold:

```sh
railway variable set --environment dev --service load --skip-deploys \
  'LUME_JOBS_DAILY=${{ingest.LUME_JOBS_DAILY}}' \
  'LUME_JOBS_LOOKBACK_DAYS=${{ingest.LUME_JOBS_LOOKBACK_DAYS}}' \
  'LUME_JOBS_QUEUE=${{ingest-queue.LUME_JOBS_QUEUE}}'
```

`ingest-queue` also gets `LUME_JOBS_QUEUE` and `LUME_JOBS_QUEUE_SINCE`. Pass a
secret on stdin so it stays out of the shell history:

```sh
railway variable set LUME_CGU_API_KEY --stdin --environment dev --service ingest
```

Do not set `LUME_PORTAL_SHOW_SANCTIONS` here. The portal is not deployed from
this project.

## Deploying

`.github/workflows/deploy.yml` deploys every service in `deploy/railway/`:

- **dev:** runs on every push to `main`.
- **prod:** runs only from *Run workflow* (`workflow_dispatch`) with
  `environment=prod` and a `ref`. Promote the commit that is already healthy in
  `dev`.

Each GitHub environment (`dev`, `prod`) needs a `RAILWAY_TOKEN` secret. It must be
a Railway project token scoped to the Railway environment of the same name.
Create the token under Project Settings → Tokens. To require an approval before
every prod deploy, add required reviewers to the `prod` GitHub environment.

To deploy by hand from a checkout:

```sh
railway up --ci --service api --environment dev
```

## Creating an API key

The API image has no `lume` CLI. Open a shell in the running API with
`railway ssh --service api --environment dev`, which needs an SSH key registered
with Railway, then run:

```sh
python - <<'PY'
import asyncio, json, os
import asyncpg
from lume_api.core.auth import create_key
from lume_api.migrations import migrate

async def main():
    connection = await asyncpg.connect(os.environ["LUME_DATABASE_URL"])
    await migrate(connection)
    issued = await create_key(connection, "smoke", "free", "test")
    await connection.close()
    print(json.dumps({"key": issued.key, "prefix": issued.display_prefix}))

asyncio.run(main())
PY
```

To run `lume keys create` from a laptop instead, Postgres needs a public TCP
proxy. Then point `LUME_DATABASE_URL` at its public URL.

## Checking a deploy

```sh
curl -fsS https://<api-domain>/healthz
curl -fsS -H "Authorization: Bearer $KEY" https://<api-domain>/v1/me
railway logs --service ingest --environment dev --lines 100
railway deployment list --service api --environment dev --json
```

To run a cron job outside its schedule, use *Run now* in the dashboard or the
`run-cron` MCP tool.

## Rollback

1. **Code:** re-run the deploy workflow with `ref` set to the last good commit
   and `environment` set to the affected environment. Every service is rebuilt
   from that commit. For a faster rollback of one service, open its previous
   deployment in the dashboard and choose *Rollback*. That reuses the old image
   and keeps the old settings.
2. **Database:** billing migrations only add tables and columns, so older code
   still runs against a newer schema. Do not restore a Postgres backup or reset
   credentials without a human decision. Those actions are destructive.
3. **Gold tables:** after a bad transform, run `lume transform` from the good
   commit. A `--full-refresh` renumbers `row_id`, so clients must resync from a
   snapshot.
4. **Lake:** the lake is append-only. A bad ingest run is replaced by running
   `lume ingest --force` for the affected partitions. Readers use the latest
   complete run.

## Cost

Railway bills usage by the minute: memory, CPU, volume, bucket storage and
egress. Check the current period with:

```sh
railway usage projects --workspace <workspace> --project lumescope --json
```

Cron services cost nothing between runs. The always-on cost is the API,
Postgres and Redis in each environment, plus storage. The Receita CNPJ base
adds tens of GB of bronze and gold. Leave it out of `dev` and size the `prod`
Postgres volume before adding it.
