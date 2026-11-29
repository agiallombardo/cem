CREATE TABLE e (id bigint, at timestamptz, created_at timestamptz) PARTITION BY RANGE ((at::date));
