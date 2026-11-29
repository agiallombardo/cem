CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE TABLE room (room_id bigint PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE booking (
  booking_id bigint PRIMARY KEY,
  room_id bigint NOT NULL REFERENCES room (room_id),
  during tstzrange NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  EXCLUDE USING gist (room_id WITH =, during WITH &&)
);
CREATE TABLE hold (
  hold_id bigint PRIMARY KEY,
  room_id bigint NOT NULL,
  during tstzrange NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT hold_room_fk FOREIGN KEY (room_id) REFERENCES room (room_id)
);
ALTER TABLE hold ADD CONSTRAINT hold_no_overlap EXCLUDE USING gist (room_id WITH =, during WITH &&);
