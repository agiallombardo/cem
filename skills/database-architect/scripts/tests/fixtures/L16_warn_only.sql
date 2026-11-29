SET lock_timeout = '3s';
ALTER TABLE invoices ALTER COLUMN total TYPE numeric(20,4);
