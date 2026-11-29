CREATE TABLE e (id bigint, at timestamp, created_at timestamptz, PRIMARY KEY (id, at)) PARTITION BY RANGE (date_trunc('day', at));
