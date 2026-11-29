CREATE TABLE orders (
  id serial,
  customer_id int REFERENCES customers(id),
  total float NOT NULL,
  placed_at timestamp,
  note varchar(255)
);
BEGIN;
CREATE INDEX CONCURRENTLY orders_x ON orders (placed_at);
COMMIT;
ALTER TABLE invoices ADD COLUMN status text NOT NULL;
ALTER TABLE invoices ALTER COLUMN total TYPE numeric(20,4);
ALTER TABLE invoices ADD CONSTRAINT fk FOREIGN KEY (customer_id) REFERENCES customers(id);
ALTER TABLE invoices ENABLE ROW LEVEL SECURITY;
UPDATE invoices SET status = 'open';
