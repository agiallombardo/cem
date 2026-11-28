\echo T1 missing guards (expect 0 rows)
SELECT * FROM core.v_missing_utc_guard;
\echo T2 review list after override on deal 4: expect deal 3 (1 vs 100) flagged, deal 4 gone
SELECT d.source_key, v.offering_id, v.bundle_quantity, v.line_quantity, v.counted_quantity, v.mode, v.needs_review FROM core.v_deal_offering v JOIN core.deal d USING (deal_id) WHERE v.bundle_quantity<>0 AND v.line_quantity<>0 ORDER BY 1,2;
\echo T3 old mode refused
INSERT INTO core.deal_offering_override (deal_id,offering_id,mode,decided_by) VALUES (3,2,'larger','t');
\echo T4 non-UTC session write refused, read ok
SET timezone='America/New_York';
SELECT core.utc_today() = (now() AT TIME ZONE 'UTC')::date AS utc_today_ok;
UPDATE core.customer SET name=name WHERE customer_id=1;
INSERT INTO core.alert (received_at, source_system_id, source_key) VALUES ('2026-11-01 00:00:00',1,'x');
SET timezone='Etc/UTC';
UPDATE core.customer SET name=name WHERE customer_id=1;
SELECT count(*) AS partitions_horizon_rows, min(contiguous_years_ahead) FROM core.v_partition_horizon;
