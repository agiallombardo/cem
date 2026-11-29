SET lock_timeout = '3s';
ALTER TABLE invoices ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
CREATE TABLE public.inv (tenant_id bigint, id bigint PRIMARY KEY, created_at timestamptz);
ALTER TABLE inv ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.inv FORCE ROW LEVEL SECURITY;
