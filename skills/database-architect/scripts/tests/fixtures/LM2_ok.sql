CREATE TABLE ev (id bigint, "at" timestamptz NOT NULL, created_at timestamptz, PRIMARY KEY (id, "at"), UNIQUE (id, "at")) PARTITION BY RANGE ("at");
