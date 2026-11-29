-- no explicit transaction control: DROP/ADD/VALIDATE all run in the tool's one transaction
SET LOCAL lock_timeout = '5s';
ALTER TABLE load_batch DROP CONSTRAINT load_batch_status_check;
ALTER TABLE load_batch ADD CONSTRAINT load_batch_status_check
  CHECK (status IN ('running','failed','stopped')) NOT VALID;
ALTER TABLE load_batch VALIDATE CONSTRAINT load_batch_status_check;
