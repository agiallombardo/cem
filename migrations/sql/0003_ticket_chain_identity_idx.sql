-- 0003, step 2 (the wrapper runs it in autocommit, after the transaction of 0003_ticket_backlog_trigger.sql committed).
-- CREATE INDEX CONCURRENTLY cannot run in a transaction and takes SHARE UPDATE EXCLUSIVE only, so loaders keep
-- writing; it waits for every transaction older than its snapshot, database-wide: run the upgrade in a quiet window.
-- core.ticket is not partitioned. A re-run is safe: IF NOT EXISTS skips a valid index, and the wrapper drops an
-- invalid one that an interrupted build left behind first.
CREATE INDEX CONCURRENTLY IF NOT EXISTS ticket_chain_identity_idx
  ON core.ticket (source_identity_id, opened_at DESC, ticket_id DESC) WHERE chain_depth > 0;
