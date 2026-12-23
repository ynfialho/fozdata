# Deploying Foz Data on Railway

The API, the Next.js portal (`web/`) and the scheduled jobs run on Railway in
the `fozdata` project.

| Environment | State | How it changes |
| --- | --- | --- |
| `dev` | running on a sample (see below) | every merge to `main` |
| `prod` | **deferred:** the environment exists but is empty | follow the playbook below, then promote by hand |

`dev` exists to prove the structure, not to hold real volume. Its manifest
override (`[environments.dev.services.pipeline.variables]` in
`deploy/railway/environment.toml`) sets a 2-day lookback, starts the queue on a
recent day and sets `FOZ_JOBS_MAX_RECORDS=500`. With that cap every
`foz ingest` passes `--max-records 500`, so each partition is completed with at
most 500 records. Every component still runs end to end: ingest, load,
transform, publish, history, prune and snapshot. A sampled partition stays
sampled; its data lives only in dev. `prod` takes no cap. Volume and scale
problems belong to the prod phase, including a queue day that blocks the daily
part (see Overlap).

**Dev Postgres tuning (not in `environment.toml`).** The dev Postgres volume is
500 MB. With the default `max_wal_size` of 1 GB, WAL alone filled it during a
transform (`PANIC: could not write to file "pg_wal/...": No space left on
device`). In `dev` this was set once, over SSH to `api`, and it persists in
`postgresql.auto.conf` on the volume:

```sql
ALTER SYSTEM SET max_wal_size = '128MB';
ALTER SYSTEM SET min_wal_size = '32MB';
SELECT pg_reload_conf();
CHECKPOINT;
```

`provision.sh` does not manage database settings, so a new environment on a
small volume needs the same statements. Making the script apply them is a
follow-up.

To stand up or repair an environment, follow
[`.claude/playbooks/provision-railway-environment.md`](../.claude/playbooks/provision-railway-environment.md).
It covers the plan check, provisioning, the token, the first deploy, smoke
checks, rollback and cost.

## Engine per environment

`dev` runs the lake engine
(`FOZ_JOBS_ENGINE=lake`, see [The pipeline](#the-pipeline)); `prod` still runs
`postgres`.

A deploy does not apply manifest variables, and `provision.sh` sets them with
`--skip-deploys`, so the running deployment keeps the old values. To change the
engine or `FOZ_DBT_LAKE_ALLOW_EMPTY`, in this order (an older image rejects a
name it does not know):

1. Wait for the deploy of the commit.
2. Run `deploy/railway/provision.sh <environment>`.
3. Run `railway redeploy --service pipeline --environment <environment> --yes`.
4. Confirm that the next daily run logs `step foz transform --target lake`.

## Layout

| Service        | Kind      | Image             | Schedule (UTC)   | What it runs |
| -------------- | --------- | ----------------- | ---------------- | ------------ |
| `api`          | web       | `Dockerfile.api`  | always on        | `uvicorn foz_api.http.health:create_served_app`; health check `GET /healthz` |
| `web`          | web       | `Dockerfile.web`  | always on        | the portal (`next build` with `output: "standalone"`, run by `node server.js`); health check `GET /robots.txt` |
| `pipeline`     | cron      | `Dockerfile.jobs` | `0 * * * *`      | `deploy/railway/pipeline/pipeline.py`: the daily part at `FOZ_JOBS_DAILY_HOUR`, then the queue, every hour |
| `Postgres`     | database  | Railway template  |                  | bronze, silver (`postgres` engine only), gold and `billing` |
| `Redis`        | database  | Railway template  |                  | rate limits, metering counters and the export queue (Valkey-compatible) |
| `lake`         | bucket    | Railway bucket    |                  | the lake, snapshots and exports |

Each service's build and deploy settings live in
`deploy/railway/<service>/railway.toml`. The folder name is the Railway service
name. Railway no longer reads these files from a service setting, so the deploy
workflow applies them with `railway environment edit` before every deploy.

### The pipeline

`pipeline` runs every hour (`deploy/railway/pipeline/pipeline.py`). Days are
São Paulo dates; the window runs from `FOZ_JOBS_LOOKBACK_DAYS` days ago to
yesterday.

**Daily part:** only in the run that starts at `FOZ_JOBS_DAILY_HOUR` (UTC, 9 by
default). It runs these steps in order:

1. For each `source:dataset` in `FOZ_JOBS_DAILY`, `foz ingest`, then
   `foz load` of the window. The load runs even when the ingest reported a
   failed partition, because it only loads complete partitions.
2. The same for each `source:dataset` in `FOZ_JOBS_TODAY`, for today only.
   These are sources that publish a snapshot of the current day, so a window
   ending yesterday holds no partition they can fetch.
3. `foz load` of each `source:dataset` in `FOZ_JOBS_QUEUE` over the window.
   This recovers a day whose queue load failed.
4. `foz transform`, once, even if a source failed. A late source should not
   hold back the others.
5. `foz snapshot <dataset> --delta` for each dataset with `redistributable: true`
   in `packages/foz_datasets/src/foz_datasets/registry.yaml`. While no dataset
   has that flag, the step logs that it wrote nothing.

**Lake engine:** `FOZ_JOBS_ENGINE` is `postgres` (the default, the chain above)
or `lake`. A blank or padded value counts as the default. With `lake`, the
daily part changes after the loads: every `foz load` also passes `--parquet`
(the queue's too), and steps 4 and 5 are replaced by:

1. `foz transform --target lake`, once. If it fails, publish, history and
   prune are skipped for every dataset, and the snapshots still run, as on
   `postgres`.
2. For each dataset of the registry, internal ones included, with the datasets
   that are `pruned_with` a parent after it: `foz publish <dataset>`, then
   `foz history <dataset>`, and, only for a dataset with a `hot_window` or
   pruned with one, `foz history <dataset> --backfill`. The backfill writes
   nothing once the lake holds every Postgres version, and otherwise brings in
   rows that reached Postgres without a publish, so a later prune can remove
   them. It reads the whole Postgres table and all history files, so datasets
   that are never pruned (internal ones, `company`) skip it. A failed backfill
   only skips the prune of its dataset and of the datasets pruned with it.
   Every successful backfill, with or without rows to write, stores in
   `gold._foz_history_state` (`dataset`, `complete_through`) how far history is
   complete. For every key, if its newest published or Postgres version has
   `updated_at <= complete_through`, that version is in the history files. A key
   changed after `complete_through` may be missing from history until its batch
   is exported. A version overwritten before the first backfill may never be in
   the lake. The value never goes back. It is null
   while history has no version, as for an empty dataset. It holds only where
   `foz publish` alone feeds Postgres, as for a prune: a Postgres-target
   `foz transform` that commits during or after a backfill can add rows stamped
   at or below it. The row is per database and assumes one lake. After a
   backfill with `FOZ_DBT_LAKE_PREFIX`, or against a replaced bucket, on a
   database that also serves another lake, the value does not apply to that
   lake: delete the dataset's row and backfill again.
3. `foz snapshot <dataset> --delta` for each redistributable dataset.
4. For each dataset with a `hot_window`, `foz prune <dataset>`. A prune needs
   the history of every dataset pruned with it, so it comes after all the
   publishes and histories, and runs only when the dataset and its children
   all published and wrote history. A dataset pruned with a parent is never
   pruned on its own. `foz prune` refuses, `--dry-run` included, while the
   dataset or a child has no row in `gold._foz_history_state`. Step 2 writes it
   in the same run, so the first deploy needs no manual step; before a prune by
   hand, run the `foz history <dataset> --backfill` the error names.

A failure stops only the dataset it happened in: a failed publish or history
skips that dataset's remaining steps and its prune (and its parent's), the
other datasets go on, and the run exits 1. Every `foz` step, in either engine,
logs one line, `step foz <arguments>: exit <code> in <seconds>s`.

**Publish guards:** the job runs `foz publish <dataset>` without flags, so two
guards can stop a dataset's publish, and with it its history and prune, until
someone reruns it by hand:

- Deleting more than 5% of the live keys stops the publish. If those deletions
  are right, run `foz publish <dataset> --allow-mass-delete`.
- Writing back to Postgres more corrected cold rows (rows outside the hot
  window, already pruned or never hot) than 5% of the live keys and more than
  1,000 rows stops the publish. This happens when a change rewrites every
  version, such as a new gold column. If the rewrite is expected, run
  `foz publish <dataset> --allow-cold-rewrite`, then `foz history <dataset>`,
  `foz history <dataset> --backfill` and `foz prune <dataset>`, which take the
  rows out of Postgres again. The prune also needs a backfill of each dataset
  pruned with it, if none has run on this database yet.

Each guard names its own flag in the one-line error. The cold-rewrite guard
does not count deletions, so a run that trips both asks for
`--allow-mass-delete` first.

Under `lake`, every load still writes Postgres `bronze` (and the Parquet copy),
while the Postgres `silver` schema is no longer written or read: silver lives in
the lake. Postgres gold is fed by `foz publish` alone.

**Empty sources:** the bronze-views step of `foz transform --target lake` fails
for a bronze source in `transform/models/sources.yml` with no Parquet in the
lake. `FOZ_DBT_LAKE_ALLOW_EMPTY` names the sources an environment never
ingests, as a comma-separated list of bronze table names; those read as empty
while they have no files, and a name that is no declared bronze source fails the
run. `dev` lists `receita_cnpj__companies,receita_cnpj__establishments`; every
other source must have files. `true` allows every source and is only for tests.

**Before setting `FOZ_JOBS_ENGINE=lake`** on an environment:

- Every bronze source not listed in `FOZ_DBT_LAKE_ALLOW_EMPTY` must have Parquet
  in the lake.
- Every partition already in Postgres bronze must have Parquet too. Otherwise
  the first publish reads the missing keys as deletions, or aborts on the
  mass-delete guard.
- Every gold table in the registry, internal ones included, must already exist
  in Postgres. The lake chain never creates one: `foz publish` aborts for a
  missing table. In a new environment, run `foz transform` (the Postgres target)
  once before its first lake run.

**A new dataset on a lake environment:** do not run a plain `foz transform` on a
pruned database. Create only the new gold table, with its silver parents, before
the dataset's first publish:

```sh
foz transform --select +<new_gold_model>
```

Keep the `+`: it rebuilds in Postgres the silver tables the model reads, from
Postgres bronze. No other gold table is written, as long as gold models read
only silver (true today). Never select an existing gold model this way, and add
no `--full-refresh`. A `relationships` test of the new model against a pruned
parent can fail the command after the table is built. The silver tables take
Postgres disk.

**No way back after a prune:** once `foz prune` has deleted rows from a database,
do not set `FOZ_JOBS_ENGINE` back to `postgres` there, and do not run a
Postgres-target `foz transform` on it. It would re-insert the pruned rows with
new `row_id` values.

**Queue:** in every run. It is for datasets that cannot keep up with one day per
day.

- It goes day by day from `FOZ_JOBS_QUEUE_SINCE` to yesterday. For each
  `source:dataset` in `FOZ_JOBS_QUEUE` without a marker for that day, it runs
  `foz ingest` and then `foz load`. The load runs whether the ingest fetched
  the day or skipped it as already complete, so a day whose load failed, or
  whose run was killed between the two steps, is loaded on the next run.
- A successful load writes the marker
  `state/pipeline/queue/<source>/<dataset>/<day>` to the lake. Days and items
  with a marker are never ingested or loaded again by the queue, so each run
  resumes where the last one stopped. A load replaces the partition's rows, so
  reloading earlier days would churn rows for sync clients.
- It stops at the first failed or blocked day. The next run retries that day.
- It never starts a new day once `FOZ_JOBS_TIME_BUDGET_SECONDS` (3000 by
  default) have passed since the run began. A day already started is finished.

With `FOZ_JOBS_MAX_RECORDS` set (dev only), every `foz transform` of the run gets
`FOZ_DBT_SAMPLE=true`, so a sample's child rows without a parent (`procurement_items`
without their `procurements`) make the gold `relationships` tests warn instead of
fail; without a cap those tests still fail the transform. The pipeline drops a
`FOZ_DBT_SAMPLE` set by hand, so the cap alone decides.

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

**One writer per partition:** `pncp:procurements` belongs to `FOZ_JOBS_DAILY`
only. If a procurements day fails and falls out of the lookback window, the
queue reports items for that day as `blocked` and stops there. Re-run that day
by hand:

```sh
foz ingest pncp procurements --since <day>
foz load pncp procurements --since <day>
```

**Receita CNPJ** (`receita_cnpj:companies receita_cnpj:establishments`) is in
the prod `FOZ_JOBS_DAILY`. Its partitions are monthly, so the daily part skips
them once they are complete. It is kept out of dev: its bronze and gold tables
take tens of GB. Under the lake engine its two bronze sources are named in
`FOZ_DBT_LAKE_ALLOW_EMPTY`.

## Variables

`deploy/railway/environment.toml` is the source of truth. It lists:

- the databases and the bucket;
- every app service's variables, as literal values or Railway references
  (`${{Postgres.DATABASE_URL}}`, `${{lake.BUCKET}}`);
- the secrets, by name only;
- per-environment overrides. Prod adds Receita CNPJ to `FOZ_JOBS_DAILY`; dev
  does not. Dev sets `FOZ_JOBS_ENGINE=lake` and
  `FOZ_DBT_LAKE_ALLOW_EMPTY`.

`deploy/railway/provision.sh [--dry-run] [--secrets-stdin] <environment>` makes Railway match the
manifest:

- It creates what is missing, renames the services listed under `renames` and
  sets every variable whose raw value differs.
- It stops the services listed under `retired`: it removes their latest
  deployment and their cron schedule, and keeps the service. Deleting a
  retired service needs a human decision.
- It never removes a variable, so an environment provisioned before the
  `LUME_*` to `FOZ_*` rename must have its leftover `LUME_*` variables deleted
  by hand before a deploy: `Settings` refuses to start while one is set.
- It never deletes anything, in Railway or in the lake bucket. The only
  deleting command is `foz lake gc`, which deletes superseded silver and gold
  run folders older than the minimum age and nothing else.
- It sets a secret only when Railway does not have it yet. The value comes from
  an environment variable of the same name or, with `--secrets-stdin`, from a
  `KEY=VALUE` line on stdin, and is never printed. Without the flag, stdin is
  never read.

Values live only in Railway, never in the repository. `.env.example` lists the
names for local runs.

`web` does not take the shared variables (database, Redis and lake
credentials): its manifest entry sets `shared_variables = false`. It holds only
the `FOZ_PORTAL_*` variables below.

## The portal

`web` reads the API of its own environment over the private network
(`FOZ_PORTAL_API_URL=http://${{api.RAILWAY_PRIVATE_DOMAIN}}:${{api.PORT}}`) and
links to the public API URL for the documentation
(`FOZ_PORTAL_API_DOCS_URL`). The manifest sets `PORT=8080` on `api` so that
reference resolves.

| Variable | Value | Notes |
| --- | --- | --- |
| `FOZ_PORTAL_API_KEY` | secret, a `pro` key of the account `foz-portal` | set once by `provision.sh`; read only by the server, never part of the build or the browser bundle |
| `FOZ_PORTAL_SITE_URL` | `https://${{RAILWAY_PUBLIC_DOMAIN}}` | the service's own domain, which `provision.sh` creates (`public_domain = true`) |
| `FOZ_PORTAL_SHOW_SANCTIONS` | `false` in `dev` and `prod` | turning it on is a variable change, not a code change |
| `FOZ_PORTAL_INDEXING` | `false` in `dev`, `true` in `prod` | `/robots.txt` answers `Disallow: /` unless this is true |
| `FOZ_PORTAL_AUTH_USER` | secret, the one user name | see [Portal login](#portal-login) |
| `FOZ_PORTAL_AUTH_PASSWORD_HASH` | secret, the PBKDF2-SHA256 hash of the password | never the password itself |
| `FOZ_PORTAL_SESSION_SECRET` | secret, at least 32 random characters | signs the session cookie (HMAC-SHA256) |

The key is issued inside the API container, like the key in the next section,
with the account `foz-portal`, the plan `pro` and the environment `live`. Pass
it to `provision.sh` on stdin without printing it:

```sh
deploy/railway/provision.sh dev --secrets-stdin <<<"FOZ_PORTAL_API_KEY=<key>"
```

Keys issued before the rename are rejected, so an environment that still holds
one must issue a new `foz_live_` key and overwrite the variable as below.

To rotate it, revoke the old one (`UPDATE billing.api_keys SET revoked_at = now()
WHERE id = <key_id>`), issue a new one, overwrite the variable with
`railway variable set FOZ_PORTAL_API_KEY --stdin --service web --environment dev`
and redeploy `web`.

### Portal login

Every page of the portal needs a session. Without one, any route answers a 307
to `<FOZ_PORTAL_SITE_URL>/entrar?next=<route>` (built from the site URL, never
from the host the container saw); only `/entrar`, `/sair`, `/robots.txt` (the
health check) and Next's static assets are open. Protected responses and the
redirect carry `Cache-Control: private, no-store`. There is one user, set by
the three secrets above; the portal fails every protected request while any of
them is missing. A successful login sets the `foz_session` cookie
(`HttpOnly`, `Secure` unless the site URL is localhost, `SameSite=Lax`), valid
for 12 hours. `GET /sair` shows a "Sair" button; its `POST` deletes the cookie.

Login limits, all kept **in the memory of each process** (with N replicas they
apply N times; dev runs one replica, and a restart resets them):

- five failed logins per client address per minute, the address being the
  `X-Real-IP` header that Railway's edge sets (the last `X-Forwarded-For` hop
  when it is absent); a successful login clears that address's count;
- twenty failed logins per minute across all addresses, since there is one user;
- at most two password checks at a time; further attempts get the generic
  error without hashing. Each attempt is counted before its password check, so
  parallel guesses cannot pass the limits.

The API keeps its own key and does not change.

The password hash is self-describing:
`pbkdf2_sha256$<iterations>$<salt>$<hash>`, base64url without padding, at
least 210000 iterations (the generator uses 600000). Generate it from stdin,
so the password stays out of shell history and process lists:

```sh
read -rs PASSWORD && printf '%s' "$PASSWORD" | pnpm -s -C web hash-password; unset PASSWORD
```

Set the three secrets once, on stdin, without printing them (`provision.sh`
sets a secret only when Railway lacks it):

```sh
deploy/railway/provision.sh dev --secrets-stdin <<EOF
FOZ_PORTAL_AUTH_USER=<user>
FOZ_PORTAL_AUTH_PASSWORD_HASH=<hash>
FOZ_PORTAL_SESSION_SECRET=$(openssl rand -base64 48)
EOF
```

To change the password, generate a new hash, overwrite it with
`railway variable set FOZ_PORTAL_AUTH_PASSWORD_HASH --stdin --service web
--environment dev` and redeploy `web`. Open sessions stay valid until they
expire; to end them at once, overwrite `FOZ_PORTAL_SESSION_SECRET` the same
way. Changing `FOZ_PORTAL_AUTH_USER` also ends every session.

`foz verify --kind page` signs in as `FOZ_VERIFY_PORTAL_USER` with
`FOZ_VERIFY_PORTAL_PASSWORD`. When either is unset it makes one up for the
run; the local portal receives only the hash and a fresh session secret.

Pages are rendered on first request and cached for 24 hours. A page for a CNPJ
the API does not know answers 404. In `dev` the portal shows only what the
sampled pipeline loaded.

## Deploying

`.github/workflows/deploy.yml` deploys every service in `deploy/railway/`:

- **dev:** runs on every push to `main`. The portal is built and deployed in the
  same run, after `api`, and the run checks that `/` answers 200 and that dev's
  `/robots.txt` disallows everything.
- A service with a folder in `deploy/railway/` that does not exist yet in the target
  environment is skipped with a warning (prod has no `web` until it is
  provisioned); `provision.sh` creates it.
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

The API image has no `foz` CLI. Open a shell in the running API with
`railway ssh --service api --environment dev`, which needs an SSH key registered
with Railway, then run:

```sh
python - <<'PY'
import asyncio, json, os
import asyncpg
from foz_api.core.auth import create_key
from foz_api.migrations import migrate

async def main():
    connection = await asyncpg.connect(os.environ["FOZ_DATABASE_URL"])
    await migrate(connection)
    issued = await create_key(connection, "smoke", "free", "test")
    await connection.close()
    print(json.dumps({"key": issued.key, "prefix": issued.display_prefix}))

asyncio.run(main())
PY
```

To run `foz keys create` from a laptop instead, Postgres needs a public TCP
proxy. Then point `FOZ_DATABASE_URL` at its public URL.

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
   On a lake environment, never roll `pipeline` back past the `FOZ-36` change,
   by either way. Commits before 309c173 ignore `FOZ_JOBS_ENGINE` and run the
   Postgres transform, which re-inserts pruned rows with new `row_id` values.
   Commits from 309c173 up to `FOZ-36` do not read the list in
   `FOZ_DBT_LAKE_ALLOW_EMPTY`, so their transform fails on an empty source. The
   workflow rebuilds every service, so to take another service further back,
   use *Rollback* on that service alone.
   A dashboard *Rollback* also restores the variables of the old deployment:
   never use it on `pipeline` for a deployment made before the lake variables
   were applied, and check that `FOZ_JOBS_ENGINE` is `lake` before `pipeline`
   runs again. Before running a commit whose `transform/models/sources.yml`
   lacks a name in `FOZ_DBT_LAKE_ALLOW_EMPTY`, remove that name from the
   variable, or the transform fails.
2. **Database:** billing migrations only add tables and columns, so older code
   still runs against a newer schema. Do not restore a Postgres backup or reset
   credentials without a human decision. Those actions are destructive.
3. **Gold tables:** after a bad transform, roll `pipeline` back to the good
   commit (on a lake environment, not past `FOZ-36`, see step 1) and run it now. That reruns the transform from the good commit; the
   lake engine then publishes it to Postgres. Under the `postgres` engine, only a
   `--full-refresh` renumbers `row_id`, and clients must then resync from a
   snapshot. Never switch a pruned database from `lake` back to `postgres` as a
   rollback (see [The pipeline](#the-pipeline)).
4. **Portal:** `web` is stateless. Roll it back like any service: re-run the
   workflow with the last good `ref`, or choose *Rollback* on its previous
   deployment in the dashboard. To take the portal offline without touching the
   API, remove its latest deployment (`railway down --service web --environment
   dev --yes`); the service, domain and variables stay. To roll back the
   `T21` change entirely, run `railway down --service web --environment <env>
   --yes`, then redeploy the commit before it; the `web` service can stay, idle,
   and costs nothing while it has no deployment.
5. **Lake:** the lake never deletes anything, with one exception: `foz lake gc`
   deletes superseded silver and gold run folders older than the minimum age
   (`--min-age-days`, at least 3, default 7) and nothing else. A lake transform
   must finish within 2 days of its start, or its run is refused at publish.
   A bad ingest run is replaced by running
   `foz ingest --force` for the affected partitions. Readers use the latest
   complete run.

## Cost

Railway bills usage by the minute: memory, CPU, volume, bucket storage and
egress. Check the current period with:

```sh
railway usage projects --workspace <workspace> --project fozdata --json
```

Cron services cost nothing between runs. The always-on cost is the API, the
portal, Postgres and Redis in each environment, plus storage. The Receita CNPJ base
adds tens of GB of bronze and gold. Leave it out of `dev` and size the `prod`
Postgres volume before adding it.
