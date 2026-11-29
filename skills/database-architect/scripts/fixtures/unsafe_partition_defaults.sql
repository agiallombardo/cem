CREATE TABLE audit_log (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, at timestamptz NOT NULL, created_at timestamptz) PARTITION BY RANGE (at);
SET lock_timeout='3s';
ALTER TABLE invoices ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now();
ALTER TABLE invoices ADD CONSTRAINT inv_chk CHECK (total >= 0) NOT VALID;
ALTER TABLE invoices ADD CONSTRAINT inv_nn CHECK (status IS NOT NULL) NOT VALID;
ALTER TABLE invoices VALIDATE CONSTRAINT inv_nn;
ALTER TABLE invoices ALTER COLUMN status SET NOT NULL;
ALTER TABLE invoices ALTER COLUMN other SET NOT NULL;
