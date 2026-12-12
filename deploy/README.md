# Deploying Lumescope on Railway

The API and the scheduled jobs run on Railway in the `lumescope` project. It has
two environments: `dev`, which gets every merge to `main`, and `prod`, which only
changes through a manual promotion. The Next.js portal (`web/`) is not deployed
from here.

## Layout

| Service        | Kind      | Image             | Schedule (UTC)   | What it runs |
| -------------- | --------- | ----------------- | ---------------- | ------------ |
| `api`          | web       | `Dockerfile.api`  | always on        | `uvicorn lume_api.http.health:create_served_app`; health check `GET /healthz` |
| `pipeline`     | cron      | `Dockerfile.jobs` | `0 9 * * *`      | the daily pipeline below |
| `ingest-queue` | cron      | `Dockerfile.jobs` | `15 * * * *`     | `lume ingest`, day by day from `LUME_JOBS_QUEUE_SINCE` to yesterday, for each `source:dataset` in `LUME_JOBS_QUEUE`; `lume load` for each day that run completed |
| `Postgres`     | database  | Railway template  |                  | bronze, silver, gold and `billing` |
| `Redis`        | database  | Railway template  |                  | rate limits, metering counters and the export queue (Valkey-compatible) |
| `lake`         | bucket    | Railway bucket    |                  | the lake, snapshots and exports |

Each service's build and deploy settings live in
`deploy/railway/<service>/railway.toml`. The folder name is the Railway service
name. Railway no longer reads these files from a service setting, so the deploy
workflow applies them with `railway environment edit` before every deploy.

### The daily pipeline

`pipeline` runs every step of the day in order, in one cron run, over the window
from `LUME_JOBS_LOOKBACK_DAYS` days ago to yesterday (São Paulo time):

1. For each `source:dataset` in `LUME_JOBS_DAILY`, `lume ingest`, then
   `lume load` of the same window. The load runs even when the ingest reported
   a failed partition, because it only loads complete partitions.
2. `lume load` of each `source:dataset` in `LUME_JOBS_QUEUE` over the same
   window. This recovers a day whose queue load failed.
3. `lume transform`, once, even if a source failed. A late source should not
   hold back the others.
4. `lume snapshot <dataset> --delta` for each dataset with `redistributable: true`
   in `packages/lume_datasets/src/lume_datasets/registry.yaml`. While no dataset
   has that flag, the step logs that it wrote nothing.

A failed step is recorded and the run moves on. The run exits non-zero if any
step failed. Every command writes straight to the service logs.

It is one service, not one cron per step, for two reasons:

- **Order without fixed times:** each step starts when the previous one ends.
  With separate crons, a slow ingest would overlap a load scheduled at a fixed
  hour.
- **The trial plan's limit of five services:** `api`, `pipeline`, `ingest-queue`,
  Postgres and Redis fit within it. The bucket is not a service.

Receita CNPJ (`receita_cnpj:companies receita_cnpj:establishments`) can go in
the prod `LUME_JOBS_DAILY`. Its partitions are monthly, so the daily run skips
them once they are complete. Keep it out of dev. Its bronze and gold tables
take tens of GB.

### The queue

`ingest-queue` is for datasets that cannot keep up with one day per day, such
as PNCP items and awards. Railway skips a cron run while the previous run is
still active, and the runner skips partitions that are already complete.
Together, they make the service a continuous queue that may run days behind.
It stops at the first failed or blocked day, and the next run retries it.

The queue loads only the days its own run completed. A load replaces the
partition's rows, so reloading every earlier day would keep growing and would
churn rows for sync clients. If a queue load fails on a day that is still in
the lookback window, the pipeline loads that day the next morning. For an
older day, run `lume load <source> <dataset> --since <day>` by hand.

Each partition has one writer. `pncp:procurements` belongs to `LUME_JOBS_DAILY`
only, never to `LUME_JOBS_QUEUE`. When two processes claim the same partition,
either one of them fails or one repeats the other's work. If a procurements day
fails and falls out of the lookback window, the queue reports items for that
day as `blocked` and stops there. Re-run that day by hand:

```sh
lume ingest pncp procurements --since <day>
lume load pncp procurements --since <day>
```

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

Both job services get the same connection variables.

- **`pipeline`** also gets `LUME_JOBS_DAILY`, `LUME_JOBS_LOOKBACK_DAYS` (7) and
  `LUME_CGU_API_KEY`. It references the queue list instead of copying it.
- **`ingest-queue`** gets `LUME_JOBS_QUEUE` and `LUME_JOBS_QUEUE_SINCE`.

```sh
railway variable set --environment dev --service pipeline --skip-deploys \
  'LUME_JOBS_DAILY=pncp:procurements pncp:contracts cgu_sanctions:ceis cgu_sanctions:cnep' \
  'LUME_JOBS_LOOKBACK_DAYS=7' \
  'LUME_JOBS_QUEUE=${{ingest-queue.LUME_JOBS_QUEUE}}'
```

Pass a secret on stdin so it stays out of the shell history:

```sh
railway variable set LUME_CGU_API_KEY --stdin --environment dev --service pipeline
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
railway logs --service pipeline --environment dev --lines 100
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
3. **Gold tables:** after a bad transform, roll `pipeline` back to the good
   commit and run it now. That reruns `lume transform` from the good commit.
   Only a `--full-refresh` renumbers `row_id`. After one, clients must resync
   from a snapshot.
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
