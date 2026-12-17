-- Whether a plan may read data outside the hot window (history). Free reads
-- only the recent window; every paid plan reads the history too.

ALTER TABLE billing.plans
ADD COLUMN history boolean NOT NULL DEFAULT false;

UPDATE billing.plans SET history = true WHERE tier <> 'free';
