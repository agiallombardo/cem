CREATE TABLE room (room_id bigint PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now());
-- FK column wrapped in an expression: the GiST index cannot serve a plain room_id lookup
CREATE TABLE b_expr (
  id bigint PRIMARY KEY,
  room_id bigint REFERENCES room (room_id),
  during tstzrange NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  EXCLUDE USING gist (COALESCE(room_id, 0) WITH =, during WITH &&)
);
-- FK column is not the leading column of the exclusion constraint
CREATE TABLE b_second (
  id bigint PRIMARY KEY,
  room_id bigint REFERENCES room (room_id),
  during tstzrange NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  EXCLUDE USING gist (during WITH &&, room_id WITH =)
);
-- leading element uses another operator
CREATE TABLE b_op (
  id bigint PRIMARY KEY,
  room_id bigint REFERENCES room (room_id),
  created_at timestamptz NOT NULL DEFAULT now(),
  EXCLUDE USING gist (room_id WITH <>)
);
