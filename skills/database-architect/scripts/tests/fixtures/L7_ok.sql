SET lock_timeout = '3s';
ALTER TABLE invoices ADD status text;
ALTER TABLE invoices ALTER status SET DEFAULT 'open';
ALTER TABLE invoices ALTER CONSTRAINT inv_fk DEFERRABLE;
