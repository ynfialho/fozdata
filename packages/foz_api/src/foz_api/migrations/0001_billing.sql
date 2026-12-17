-- Accounts, plans, API keys and daily usage. Limits live in billing.plans, so
-- moving a customer to a bigger plan or selling an extra limit is an UPDATE.

CREATE TABLE billing.plans (
    id text PRIMARY KEY,
    name text NOT NULL,
    requests_per_second double precision NOT NULL
    CHECK (requests_per_second > 0),
    burst integer NOT NULL CHECK (burst >= 1),
    records_per_month bigint CHECK (records_per_month >= 0),
    exports_per_month integer CHECK (exports_per_month >= 0),
    snapshots boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE billing.accounts (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL UNIQUE,
    plan_id text NOT NULL REFERENCES billing.plans (id),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE billing.api_keys (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id bigint NOT NULL REFERENCES billing.accounts (id),
    display_prefix text NOT NULL,
    key_hash text NOT NULL UNIQUE CHECK (key_hash ~ '^[0-9a-f]{64}$'),
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);

CREATE INDEX api_keys_account_id_idx ON billing.api_keys (account_id);

CREATE TABLE billing.usage_daily (
    account_id bigint NOT NULL REFERENCES billing.accounts (id),
    day date NOT NULL,
    records bigint NOT NULL DEFAULT 0 CHECK (records >= 0),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, day)
);

-- Starting points from the plan, not prices. API Scale is set per contract:
-- its records quota is NULL (unlimited) and its rate is raised per account by
-- moving it to a dedicated plan row.
INSERT INTO billing.plans (
    id, name, requests_per_second, burst, records_per_month,
    exports_per_month, snapshots
) VALUES
('free', 'Free', 2, 10, 10000, 0, false),
('essential', 'Essential', 10, 50, 1000000, 5, false),
('pro', 'Pro', 50, 200, 20000000, 50, true),
('scale', 'API Scale', 200, 1000, NULL, NULL, true);
