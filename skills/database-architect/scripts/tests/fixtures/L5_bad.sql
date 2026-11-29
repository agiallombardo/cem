CREATE TABLE public.orders (id bigint PRIMARY KEY, customer_id bigint REFERENCES customers(id), created_at timestamptz);
CREATE INDEX other_idx ON other (customer_id);
