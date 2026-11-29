CREATE TABLE public.orders (id bigint NOT NULL, customer_id bigint, created_at timestamptz);
ALTER TABLE ONLY public.orders ADD CONSTRAINT orders_pkey PRIMARY KEY (id);
CREATE TABLE orders_copy AS SELECT * FROM orders;
CREATE TABLE orders_like (LIKE orders INCLUDING ALL);
