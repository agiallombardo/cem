CREATE TABLE a (
  k1 bigint, k2 bigint,
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE NULLS NOT DISTINCT (k1, k2)
);
CREATE TABLE b (
  k text UNIQUE NULLS NOT DISTINCT,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE c (k int, created_at timestamptz NOT NULL DEFAULT now());
ALTER TABLE c ADD CONSTRAINT c_k_key UNIQUE NULLS NOT DISTINCT (k);
CREATE TABLE d (k int, created_at timestamptz NOT NULL DEFAULT now());
CREATE UNIQUE INDEX d_k_idx ON d (k) NULLS NOT DISTINCT;
