# Deploying Lumescope on Railway

The API and the scheduled jobs run on Railway in the `lumescope` project. The
Next.js portal (`web/`) is not deployed from here.

| Environment | State | How it changes |
| --- | --- | --- |
| `dev` | running on a sample (see below) | every merge to `main` |
| `prod` | **deferred:** the environment exists but is empty | follow the playbook below, then promote by hand |

`dev` exists to prove the structure, not to hold real volume. Its manifest
override (`[environments.dev.services.pipeline.variables]` in
`deploy/railway/environment.toml`) sets a 2-day lookback, starts the queue on a
recent day and sets `LUME_JOBS_MAX_RECORDS=500`. With that cap every
`lume ingest` passes `--max-records 500`, so each partition is completed with at
most 500 records. Every component still runs end to end: ingest, load,
transform and snapshot. A sampled partition stays sampled; its data lives only
in dev. `prod` takes no cap. Volume and scale problems belong to the prod
phase, including a queue day that blocks the daily part (see Overlap).

To stand up or repair an environment, follow
[`.claude/playbooks/provision-railway-environment.md`](../.claude/playbooks/provision-railway-environment.md).
It covers the plan check, provisioning, the token, the first deploy, smoke
checks, rollback and cost.

## Layout

| Service        | Kind      | Image             | Schedule (UTC)   | What it runs |
| -------------- | --------- | ----------------- | ---------------- | ------------ |
| `api`          | web       | `Dockerfile.api`  | always on        | `uvicorn lume_api.http.health:create_served_app`; health check `GET /healthz` |
| `pipeline`     | cron      | `Dockerfile.jobs` | `0 * * * *`      | `deploy/railway/pipeline/pipeline.py`: the daily part at `LUME_JOBS_DAILY_HOUR`, then the queue, every hour |
| `Postgres`     | database  | Railway template  |                  | bronze, silver, gold and `billing` |
| `Redis`        | database  | Railway template  |                  | rate limits, metering counters and the export queue (Valkey-compatible) |
| `lake`         | bucket    | Railway bucket    |                  | the lake, snapshots and exports |

Each service's build and deploy settings live in
`deploy/railway/<service>/railway.toml`. The folder name is the Railway service
name. Railway no longer reads these files from a service setting, so the deploy
workflow applies them with `railway environment edit` before every deploy.

### The pipeline

`pipeline` runs every hour (`deploy/railway/pipeline/pipeline.py`). Days are
São Paulo dates; the window runs from `LUME_JOBS_LOOKBACK_DAYS` days ago to
yesterday.

**Daily part:** only in the run that starts at `LUME_JOBS_DAILY_HOUR` (UTC, 9 by
default). It runs these steps in order:

1. For each `source:dataset` in `LUME_JOBS_DAILY`, `lume ingest`, then
   `lume load` of the window. The load runs even when the ingest reported a
   failed partition, because it only loads complete partitions.
2. The same for each `source:dataset` in `LUME_JOBS_TODAY`, for today only.
   These are sources that publish a snapshot of the current day, so a window
   ending yesterday holds no partition they can fetch.
3. `lume load` of each `source:dataset` in `LUME_JOBS_QUEUE` over the window.
   This recovers a day whose queue load failed.
4. `lume transform`, once, even if a source failed. A late source should not
   hold back the others.
5. `lume snapshot <dataset> --delta` for each dataset with `redistributable: true`
   in `packages/lume_datasets/src/lume_datasets/registry.yaml`. While no dataset
   has that flag, the step logs that it wrote nothing.

**Queue:** in every run. It is for datasets that cannot keep up with one day per
day.

- It goes day by day from `LUME_JOBS_QUEUE_SINCE` to yesterday. For each
  `source:dataset` in `LUME_JOBS_QUEUE` without a marker for that day, it runs
  `lume ingest` and then `lume load`. The load runs whether the ingest fetched
  the day or skipped it as already complete, so a day whose load failed, or
  whose run was killed between the two steps, is loaded on the next run.
- A successful load writes the marker
  `state/pipeline/queue/<source>/<dataset>/<day>` to the lake. Days and items
  with a marker are never ingested or loaded again by the queue, so each run
  resumes where the last one stopped. A load replaces the partition's rows, so
  reloading earlier days would churn rows for sync clients.
- It stops at the first failed or blocked day. The next run retries that day.
- It never starts a new day once `LUME_JOBS_TIME_BUDGET_SECONDS` (3000 by
  default) have passed since the run began. A day already started is finished.

A failed step is recorded and the run moves on. The run exits 1 if any daily
step or queue day failed. Every command writes straight to the service logs.

**Overlap:** Railway skips a cron run while the previous run is still active,
so runs never overlap. The budget keeps most runs under an hour. A single queue
day can still take longer: for PNCP items at 0.5 req/s, a day takes about 39
hours. While that day runs, the hourly runs are skipped, and so is the daily
part. It resumes in the first 09:00 run after that day finishes. This is
deferred to the prod phase; dev's record cap keeps its queue days short.

It is one service for two reasons:

- **Order without fixed times:** each step starts when the previous one ends.
- **Plan limits:** `api`, `pipeline`, Postgres and Redis fit the trial's five
  services, with one to spare. The bucket is not a service.

**Recovery:** a queue day with a failed load has no marker, so the next run
loads it again. Within the lookback window the daily part also reloads it.

**One writer per partition:** `pncp:procurements` belongs to `LUME_JOBS_DAILY`
only. If a procurements day fails and falls out of the lookback window, the
queue reports items for that day as `blocked` and stops there. Re-run that day
by hand:

```sh
lume ingest pncp procurements --since <day>
lume load pncp procurements --since <day>
```

**Receita CNPJ** (`receita_cnpj:companies receita_cnpj:establishments`) is in
the prod `LUME_JOBS_DAILY`. Its partitions are monthly, so the daily part skips
them once they are complete. It is kept out of dev: its bronze and gold tables
take tens of GB.

## Variables

`deploy/railway/environment.toml` is the source of truth. It lists:

- the databases and the bucket;
- every app service's variables, as literal values or Railway references
  (`${{Postgres.DATABASE_URL}}`, `${{lake.BUCKET}}`);
- the secrets, by name only;
- per-environment overrides. Prod adds Receita CNPJ to `LUME_JOBS_DAILY`; dev
  does not.

`deploy/railway/provision.sh [--dry-run] [--secrets-stdin] <environment>` makes Railway match the
manifest:

- It creates what is missing, renames the services listed under `renames` and
  sets every variable whose raw value differs.
- It stops the services listed under `retired`: it removes their latest
  deployment and their cron schedule, and keeps the service. Deleting a
  retired service needs a human decision.
- It never deletes anything.
- It sets a secret only when Railway does not have it yet. The value comes from
  an environment variable of the same name or, with `--secrets-stdin`, from a
  `KEY=VALUE` line on stdin, and is never printed. Without the flag, stdin is
  never read.

Values live only in Railway, never in the repository. `.env.example` lists the
names for local runs.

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
