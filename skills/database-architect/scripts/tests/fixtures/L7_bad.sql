SET lock_timeout = '3s';
ALTER TABLE invoices ADD status text NOT NULL;
ALTER TABLE invoices ALTER total TYPE numeric(20,4);
ALTER TABLE invoices ALTER COLUMN "total" TYPE numeric(20,4);
ALTER TABLE invoices ALTER status SET NOT NULL;
