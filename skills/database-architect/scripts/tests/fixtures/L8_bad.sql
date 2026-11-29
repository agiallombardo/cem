SET lock_timeout = '3s';
ALTER TABLE invoices RENAME TO bills;
ALTER TABLE bills RENAME COLUMN "Total" TO total_amount;
