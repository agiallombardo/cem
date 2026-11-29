CREATE TABLE plain_unique (k int UNIQUE, created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE distinct_unique (k int, created_at timestamptz NOT NULL DEFAULT now(), UNIQUE NULLS DISTINCT (k));
CREATE TABLE nothing (k int, created_at timestamptz NOT NULL DEFAULT now());
CREATE UNIQUE INDEX nothing_k ON nothing (k);
