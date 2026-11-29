SET lock_timeout = '3s';
ALTER TABLE invoices ADD COLUMN amount numeric(12,2), ADD COLUMN paid_at timestamptz, ALTER COLUMN total TYPE numeric(20,4);
CREATE TABLE neo (id bigint PRIMARY KEY, created_at timestamptz);
ALTER TABLE neo ADD COLUMN price numeric(10,2);
ALTER TABLE neo ADD COLUMN currency char(3);
