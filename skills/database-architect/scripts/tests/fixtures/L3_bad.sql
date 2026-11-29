SET lock_timeout = '3s';
ALTER TABLE invoices ADD CONSTRAINT "inv_cust_fk" FOREIGN KEY (customer_id) REFERENCES customers(id);
