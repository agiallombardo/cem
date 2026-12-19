-- 0003: two fixes found by the cold reviews. Nothing else changes.
--
-- 1. core.queue_ticket_rebuild(): a status-only change queued LEAST(today, resolved/closed day) whenever the ticket
--    has no resolved_at and no closed_at (old or new), which is today. The daily rollup counts a ticket in
--    open_backlog_count on the days before its first end time only while it is counted: its current norm_status is
--    open, or it has a resolved_at or a closed_at (src/cem/summary/rollup.py). A status-only change that flips
--    that counted state (an open ticket closed with no time, a non-open ticket whose time is filled in or cleared,
--    an open ticket with a closed_at that goes non-open with the time cleared, a reopen) changes every day since
--    the ticket opened, and a rebuild queued from today left all of them but the lookback wrong (a from-scratch
--    rebuild then gave a different answer). j now looks up is_open of the old and the new norm_status (a primary
--    key lookup on core.norm_status). A status-only change takes the cheap branch (the earlier of today and the
--    resolved/closed days) only when the counted state is the same before and after:
--    (old is_open OR old resolved_at OR old closed_at) = (new ...). Any other status-only change is queued from the
--    ticket's first day (its opened day, or the start of its chain), as every other change is. This also stops
--    over-queuing: a source_status-only change, or an open to open norm_status move, on a long-open ticket with no
--    times changes no day and queues only today. The function body is the baseline's (0001, unchanged by 0002), character for character, except for
--    the two scalar subqueries added to the select list of j and the condition of the first WHEN of the CASE that
--    picks the day.
--
-- 2. ticket_chain_identity_idx (core.ticket (source_identity_id, opened_at DESC, ticket_id DESC) WHERE
--    chain_depth > 0), built by the wrapper in autocommit (CREATE INDEX CONCURRENTLY, 0003_ticket_chain_identity_idx.sql):
--    the customer ticket page (src/cem/repositories/customers.py) reads one identity's chained tickets
--    without reading the whole hub's chained tickets (ticket_chain_idx is keyed by chain root).
--
-- Grant note (no SQL here): the new function reads core.norm_status as the updating role (it is not SECURITY
-- DEFINER), so every role that updates core.ticket needs SELECT on core.norm_status before this runs, and a
-- database already at b0002 needs the grant before it upgrades (README, "Grants"). The Alembic revision checks this
-- before this file runs and refuses the upgrade, naming the roles, when a role can UPDATE core.ticket without it.
--
-- Runs in one transaction. Locks: CREATE OR REPLACE FUNCTION takes a lock on the function only; no table is
-- locked. The lock timeout is the transaction's, so a blocked catalog update fails fast instead of queueing.
SET LOCAL lock_timeout = '5s';

CREATE OR REPLACE FUNCTION core.queue_ticket_rebuild() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
  v_ignore text[] := ARRAY['updated_at', 'created_at', 'source_updated_at', 'source_url', 'source_number',
                           'source_product', 'source_class', 'source_severity', 'source_priority', 'norm_priority',
                           'assignee_id', 'team_id', 'on_hold_seconds', 'reassignment_count', 'source_metrics',
                           'opened_at_is_estimated'];
  v_status text[] := ARRAY['norm_status', 'source_status', 'resolved_at', 'closed_at'];
  v_today date := core.utc_today();
  v_ids bigint[]; v_days date[]; v_changed text; v_rest text;
BEGIN
  -- a statement that touched no row (its transition tables are empty) has nothing to queue
  IF TG_OP = 'DELETE' THEN
    IF NOT EXISTS (SELECT 1 FROM old_rows) THEN RETURN NULL; END IF;
  ELSIF NOT EXISTS (SELECT 1 FROM new_rows) THEN RETURN NULL;     -- an update has old rows exactly when it has new ones
  END IF;
  IF TG_OP = 'INSERT' THEN
    WITH r AS (
      SELECT n.source_identity_id AS i, n.chain_root_ticket_id AS root, n.chain_depth > 0 AS chained,
             (LEAST(n.opened_at, n.resolved_at, n.closed_at,
                    CASE WHEN n.chain_depth > 0 THEN core.ticket_chain_start(n.chain_root_ticket_id) END)
              AT TIME ZONE 'UTC')::date AS d
      FROM new_rows n
    ), c AS (
      SELECT r.i, r.d FROM r
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.root) AS ci(i) WHERE r.chained
    )
    SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
    FROM (SELECT c.i, min(c.d) AS d FROM c GROUP BY c.i) x;
  ELSIF TG_OP = 'DELETE' THEN
    -- The chain start is read from the rows that remain (core.ticket_chain_start) AND from the deleted rows of the same
    -- chain themselves: when a whole chain goes in one statement nothing remains to read, and each deleted hop's
    -- identity still has to be queued from the start of the chain, because the day its rows were counted on was the
    -- chain's start, not its own opened day.
    WITH r AS (
      SELECT o.source_identity_id AS i, o.chain_root_ticket_id AS root, o.chain_depth > 0 AS chained,
             (LEAST(o.opened_at, o.resolved_at, o.closed_at,
                    min(o.opened_at) OVER (PARTITION BY o.chain_root_ticket_id),
                    CASE WHEN o.chain_depth > 0 THEN core.ticket_chain_start(o.chain_root_ticket_id) END)
              AT TIME ZONE 'UTC')::date AS d
      FROM old_rows o
    ), c AS (
      SELECT r.i, r.d FROM r
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.root) AS ci(i) WHERE r.chained
    )
    SELECT array_agg(x.i), array_agg(x.d) INTO v_ids, v_days
    FROM (SELECT c.i, min(c.d) AS d FROM c GROUP BY c.i) x;
  ELSE
    v_changed := core.row_compare_sql('core.ticket'::regclass, v_ignore, false);
    v_rest := core.row_compare_sql('core.ticket'::regclass, v_ignore || v_status, true);
    EXECUTE format($q$
    WITH j AS MATERIALIZED (            -- the rows that changed outside the housekeeping list
      SELECT n.source_identity_id AS ni, o.source_identity_id AS oi,
             n.chain_root_ticket_id AS nroot, o.chain_root_ticket_id AS oroot,
             n.opened_at AS n_opened, o.opened_at AS o_opened,
             n.resolved_at AS n_res, o.resolved_at AS o_res, n.closed_at AS n_clo, o.closed_at AS o_clo,
             (SELECT s.is_open FROM core.norm_status s WHERE s.code = o.norm_status) AS o_open,
             (SELECT s.is_open FROM core.norm_status s WHERE s.code = n.norm_status) AS n_open,
             (%2$s) AS status_only,        -- nothing changed but status, resolved and closed (and housekeeping)
             n.chain_depth > 0 OR EXISTS (SELECT 1 FROM core.ticket s WHERE s.migrated_from_ticket_id = n.ticket_id) AS nchained
      FROM new_rows n
      JOIN old_rows o ON o.ticket_id = n.ticket_id
      WHERE %1$s
    ), r AS (
      SELECT j.*,
             CASE WHEN j.status_only AND (j.o_open OR j.o_res IS NOT NULL OR j.o_clo IS NOT NULL)
                                       = (j.n_open OR j.n_res IS NOT NULL OR j.n_clo IS NOT NULL)
                  THEN LEAST($1, (LEAST(j.o_res, j.n_res, j.o_clo, j.n_clo) AT TIME ZONE 'UTC')::date)
                  ELSE (LEAST(j.o_opened, j.n_opened, j.o_res, j.n_res, j.o_clo, j.n_clo,
                              CASE WHEN j.nchained THEN core.ticket_chain_start(j.nroot) END,
                              CASE WHEN j.oroot IS DISTINCT FROM j.nroot THEN core.ticket_chain_start(j.oroot) END)
                        AT TIME ZONE 'UTC')::date END AS d
      FROM j
    ), c AS (
      SELECT r.ni AS i, r.d FROM r
      UNION ALL
      SELECT r.oi, r.d FROM r WHERE r.oi IS DISTINCT FROM r.ni
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.nroot) AS ci(i)
      WHERE NOT r.status_only AND r.nchained
      UNION ALL
      SELECT ci.i, r.d FROM r CROSS JOIN LATERAL core.ticket_chain_identities(r.oroot) AS ci(i)
      WHERE NOT r.status_only AND r.oroot IS DISTINCT FROM r.nroot
    )
    SELECT array_agg(x.i), array_agg(x.d)
    FROM (SELECT c.i, min(c.d) AS d FROM c GROUP BY c.i) x$q$, v_changed, v_rest)
    INTO v_ids, v_days USING v_today;
  END IF;
  IF v_ids IS NOT NULL THEN
    PERFORM core.queue_identity_days('ticket', v_ids, v_days, 'ticket ' || lower(TG_OP));
  END IF;
  RETURN NULL;
END $$;
