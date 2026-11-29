CREATE TABLE ev (id bigint GENERATED ALWAYS AS IDENTITY, at timestamptz, created_at timestamptz, PRIMARY KEY (id, at)) PARTITION BY RANGE (at);
