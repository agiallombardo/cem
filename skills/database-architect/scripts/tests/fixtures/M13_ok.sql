CREATE TABLE fresh (id bigint PRIMARY KEY, status text, created_at timestamptz);
UPDATE fresh SET status = 'x' WHERE status IS NULL;
UPDATE invoices SET status = 'x' WHERE id = 5;
UPDATE invoices SET status = 'x' WHERE id IN (SELECT id FROM invoices WHERE status IS NULL LIMIT 1000);
DELETE FROM invoices WHERE id >= 1 AND id < 5000;
