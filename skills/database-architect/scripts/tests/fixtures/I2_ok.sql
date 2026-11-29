BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE load_batch ADD CONSTRAINT load_batch_status_check
  CHECK (status IN ('running','failed','stopped')) NOT VALID;
COMMIT;
BEGIN;
SET LOCAL lock_timeout = '5s';
ALTER TABLE load_batch VALIDATE CONSTRAINT load_batch_status_check;
COMMIT;
