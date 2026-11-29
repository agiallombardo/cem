SET lock_timeout = '3s';
ALTER TABLE invoices ADD COLUMN amount float, ADD COLUMN paid_at timestamp, ALTER COLUMN total TYPE double precision;
ALTER TABLE invoices ADD COLUMN v varchar(255), ADD COLUMN m money, ALTER COLUMN id TYPE integer USING id::int;
CREATE TABLE neo (id bigint PRIMARY KEY, created_at timestamptz);
ALTER TABLE neo ADD COLUMN price numeric(10,2);
