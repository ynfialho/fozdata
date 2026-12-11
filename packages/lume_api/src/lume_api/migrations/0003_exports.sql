-- Export jobs. POST /v1/exports inserts a queued row and wakes a worker
-- through Redis; the worker claims it, writes the files to the lake and
-- records them here. Exports this month that did not fail count against
-- billing.plans.exports_per_month (NULL: unlimited, 0: none).

CREATE TABLE billing.exports (
    id text PRIMARY KEY,
    account_id bigint NOT NULL REFERENCES billing.accounts (id),
    dataset text NOT NULL,
    format text NOT NULL CHECK (format IN ('parquet', 'ndjson')),
    filters jsonb NOT NULL DEFAULT '[]'::jsonb,
    status text NOT NULL DEFAULT 'queued'
    CHECK (status IN ('queued', 'running', 'complete', 'failed')),
    created_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    finished_at timestamptz,
    as_of timestamptz,
    row_count bigint CHECK (row_count >= 0),
    files jsonb,
    error text
);

CREATE INDEX exports_account_created_idx ON billing.exports (
    account_id, created_at
);

CREATE INDEX exports_queued_idx ON billing.exports (created_at)
WHERE status = 'queued';
