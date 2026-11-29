UPDATE invoices SET status = 'x' WHERE status IS NULL;
DELETE FROM invoices WHERE status = 'old';
