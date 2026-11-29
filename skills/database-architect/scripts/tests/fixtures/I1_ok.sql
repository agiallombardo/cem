-- no explicit BEGIN: the migration tool wraps this file in a transaction, so SET LOCAL is effective
SET LOCAL lock_timeout = '5s';
ALTER TABLE accounts ADD COLUMN note text;
