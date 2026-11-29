BEGIN;
SET LOCAL lock_timeout = '5s';
CREATE INDEX CONCURRENTLY orders_a_idx ON orders (a);
COMMIT;
