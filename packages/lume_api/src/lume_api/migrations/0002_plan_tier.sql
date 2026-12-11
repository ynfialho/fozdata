-- A plan's tier says which datasets it may read (registry min_plan). Dedicated
-- plan rows, such as an API Scale plan with a raised rate, name their own tier
-- instead of being ranked by their id.

ALTER TABLE billing.plans
ADD COLUMN tier text NOT NULL DEFAULT 'free'
CHECK (tier IN ('free', 'essential', 'pro', 'scale'));

UPDATE billing.plans SET tier = id WHERE id IN ('free', 'essential', 'pro', 'scale');

ALTER TABLE billing.plans ALTER COLUMN tier DROP DEFAULT;
