-- Apply to an existing orders database after the old scenario has stopped.
BEGIN;
DROP TABLE IF EXISTS user_features;
DROP TABLE IF EXISTS models;
COMMIT;
