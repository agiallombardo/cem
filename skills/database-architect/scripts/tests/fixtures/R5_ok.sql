CREATE TABLE t (id bigint, a text, created_at timestamptz, PRIMARY KEY (id)) PARTITION BY RANGE (a COLLATE "C" text_ops);
