SET lock_timeout = '3s';
CREATE TABLE cfg (sep text CHECK (sep IN (',', ';')), note text DEFAULT E'it\'s; -- fine', id bigint, created_at timestamptz, PRIMARY KEY (id));
CREATE FUNCTION reset() RETURNS void LANGUAGE plpgsql AS $fn$
BEGIN
  UPDATE accounts SET balance = 0;
  ALTER TABLE accounts ADD COLUMN x text NOT NULL;
END $fn$;
COMMENT ON TABLE cfg IS 'a; update foo set y=1';
/* outer /* nested */ ALTER TABLE other ADD COLUMN y text NOT NULL; */
