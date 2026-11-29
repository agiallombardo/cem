SET lock_timeout = '3s';
ALTER TABLE invoices RENAME CONSTRAINT inv_chk TO invoices_total_chk;
