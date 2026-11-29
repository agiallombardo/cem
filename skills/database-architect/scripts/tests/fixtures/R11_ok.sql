SET lock_timeout = '3s';
ALTER TABLE t ADD COLUMN a int DEFAULT 0;
ALTER TABLE t ADD COLUMN b varchar(10) DEFAULT 'a'::varchar(10);
ALTER TABLE t ADD COLUMN c numeric(10,2) DEFAULT 0::numeric(10,2);
ALTER TABLE t ADD COLUMN f numeric DEFAULT CAST(1 AS numeric(5,2));
