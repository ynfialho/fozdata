# Playbook: provision-railway-environment

Stands up one Foz Data environment on Railway from the versioned manifest
(`deploy/railway/environment.toml`), deploys it, proves it works and records its
cost. Use it for a new environment or to bring an existing one back in line with
the manifest. The examples use the environment `staging` and the daily item
`acme_weather:daily_readings`. Both are fictitious.

## Params

| Name | Type | Example | Notes |
| --- | --- | --- | --- |
| `environment` | lowercase kebab-case | `staging` | Railway environment and GitHub environment of the same name |
| `secrets` | list of variable names | `FOZ_CGU_API_KEY` | every name under `secrets` in the manifest; values come from the user, or for `FOZ_PORTAL_API_KEY` from a `pro` key issued in the API container (`deploy/README.md`, The portal) |

## Preconditions

Commands that must pass before step 1. Stop if any fails.

```sh
git status --porcelain                                     # empty
scripts/check.sh --fast                                    # exit 0
railway whoami --json                                      # signed in
railway status --json | jq -r .name                        # the linked project name
uv run python -c "import tomllib; tomllib.load(open('deploy/railway/environment.toml','rb'))"   # the manifest parses
```

## Steps

Each step names what it changes and the command that confirms it. Railway
actions that delete a service, volume or bucket, restore a backup, or reset a
password need a human decision. This playbook never takes them. Nothing here
deletes lake objects; the single exception in the project is `foz lake gc`,
which deletes superseded silver and gold run folders older than the minimum
age and nothing else.

1. **Check the plan and its limits.** The manifest needs Postgres, Redis, a
   bucket and one service per `deploy/railway/<service>/` folder.
   Confirm: run
   `railway api 'query { me { workspaces { name plan customer { isTrialing creditBalance } } } }'`
   and `railway service list --environment <environment> --json`. The plan must
   allow that many services; a trial allows five per project. If it does not,
   stop and report what the user must upgrade.
2. **Edit the manifest, if this environment differs** from the shared values.
   In `deploy/railway/environment.toml`, add:
   - `[environments.<environment>.services.<service>.variables]` overrides;
   - `renames` for services that already exist under an old name;
   - `retired` for services the manifest no longer has. They are stopped,
     never deleted; deleting one needs the user's confirmation. Example: a `staging` override that drops
   `acme_weather:daily_readings` from `FOZ_JOBS_DAILY`.
   Confirm: `uv run pytest tests/test_provision.py` exits 0.
3. **Dry run.** Nothing changes in this step.
   Confirm: `deploy/railway/provision.sh --dry-run <environment>`
   prints only `would ...` lines you expect, then `dry run: nothing changed`.
   Any `would rename` or `would add` must be intended. A `missing secret` line
   means the user has to provide that value.
4. **Apply.** The user passes the secrets on stdin; never echo them:
   ```sh
   deploy/railway/provision.sh <environment> --secrets-stdin < secrets.env   # KEY=VALUE lines, file outside the repo
   ```
   Confirm: run `deploy/railway/provision.sh <environment>` again. It
   prints only `environment <environment> matches environment.toml` and exits 0.
5. **Token (user step).** In Railway, create a project token scoped to
   `<environment>` (Project Settings → Tokens). In GitHub, store it as the
   secret `RAILWAY_TOKEN` of the GitHub environment `<environment>`.
   Confirm: `gh secret list --env <environment>` lists `RAILWAY_TOKEN`.
6. **First deploy.** Run the deploy workflow for the environment. It applies
   every `deploy/railway/*/railway.toml` and builds each service.
   ```sh
   gh workflow run deploy.yml --ref <branch-or-main> -f environment=<environment> -f ref=<commit>
   gh run watch "$(gh run list --workflow deploy.yml --limit 1 --json databaseId --jq '.[0].databaseId')" --exit-status
   ```
   Confirm: the run is green. Its last step prints `{"status": "ok"}`.
7. **Smoke checks.**
   - `curl -fsS https://<api-domain>/healthz` returns `{"status": "ok"}`. Get
     the domain from `railway domain --service api --environment <environment> --json`.
   - Issue a test key inside the API container with `railway ssh --service api
     --environment <environment>` (an SSH key must be registered with Railway),
     using the snippet in `deploy/README.md`.
   - `curl -fsS -H "Authorization: Bearer <key>" https://<api-domain>/v1/me`
     returns 200 and the plan.
   - Portal: `curl -fsS https://<web-domain>/robots.txt` (the domain comes from
     `railway domain list --service web --environment <environment> --json`)
     answers `Disallow: /` unless the environment sets `FOZ_PORTAL_INDEXING=true`,
     and `/fornecedor/<cnpj>` of a supplier the API knows answers 200.
   - Revoke the key in the same shell:
     `UPDATE billing.api_keys SET revoked_at = now() WHERE id = <key_id>`. The
     API caches keys for up to 60 seconds.
   Confirm: after 60 seconds, the same `/v1/me` call returns 401.
8. **Scheduled job.** If `FOZ_JOBS_ENGINE` is `lake` in a new environment, first
   run `foz transform` (the Postgres target) once against its database, as
   [Before setting `FOZ_JOBS_ENGINE=lake`](../../deploy/README.md#the-pipeline)
   says. Start `pipeline` once with *Run now* in the dashboard (or
   the `run-cron` MCP tool). The daily part runs only at `FOZ_JOBS_DAILY_HOUR`.
   To check it outside that hour, set the variable to the current UTC hour for
   one run, then set it back.
   Confirm: `railway logs --service pipeline --environment <environment> --lines 200`
   shows the queue's first day: a result line for each queue item. The lake
   bucket then holds a marker `state/pipeline/queue/<source>/<dataset>/<day>`
   for each item loaded. In the daily
   run it shows one result line per daily item, then `foz transform` (with
   `--target lake` on the lake engine). The run
   exits 0, or exits 1 with the failing step named in the log.
9. **Rollback drill.** Write down the last green commit of the environment. That
   is what you redeploy to roll back (see `deploy/README.md`, Rollback).
   Confirm: `railway deployment list --service api --environment <environment> --json`
   shows the deployment of that commit with status `SUCCESS`.
10. **Cost.** After a few hours of runtime, read
    `railway usage projects --workspace <workspace> --project <project> --json`.
    Extrapolate the per-service dollars to a month and add the plan fee. State
    the exchange rate you used.
    Confirm: the PR body has the measured figure and the monthly estimate.

## Proof

Paste into the PR body:

```text
provision.sh <environment>    environment <environment> matches environment.toml
deploy.yml run                <url>  success
GET /healthz                  200 {"status": "ok"}
GET /v1/me (test key)         200, then 401 after revocation
pipeline run-now              exit <code>, results per item
cost                          $<measured> over <hours> h, about R$ <monthly>/month
```

## Done when

- [ ] `scripts/check.sh` exits 0.
- [ ] `deploy/railway/provision.sh <environment>` exits 0 with no change.
- [ ] The deploy run for `<environment>` is green and the smoke checks pass.
- [ ] The test key is revoked.
- [ ] Only `deploy/railway/environment.toml` changed in the repository (step 2),
      if anything did (`git diff --stat main...HEAD`).
