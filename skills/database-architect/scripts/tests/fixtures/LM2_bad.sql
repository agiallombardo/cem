CREATE TABLE ev (id bigint, "at" timestamptz NOT NULL, created_at timestamptz, PRIMARY KEY (id, "at"), UNIQUE (id)) PARTITION BY RANGE ("at");
