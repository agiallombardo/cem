SET lock_timeout = '3s';
﻿-- ddl-lint: ignore the table is empty
ALTER TABLE halls ADD CONSTRAINT no_overlap EXCLUDE USING gist (r WITH =);
