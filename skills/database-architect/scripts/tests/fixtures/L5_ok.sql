CREATE TABLE public.orders (id bigint PRIMARY KEY, customer_id bigint REFERENCES customers(id), created_at timestamptz);
CREATE INDEX orders_cust_idx ON "public"."orders" (customer_id);
CREATE TABLE Items (id bigint PRIMARY KEY, order_id bigint REFERENCES orders(id), created_at timestamptz);
CREATE INDEX items_order_idx ON ITEMS (order_id);
