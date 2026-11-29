SET lock_timeout = '3s';
ALTER TABLE invoices ADD COLUMN memo text, ADD CONSTRAINT memo_nn CHECK (memo IS NOT NULL) NOT VALID;
ALTER TABLE invoices ADD COLUMN memo2 text;
ALTER TABLE invoices VALIDATE CONSTRAINT memo_nn;
