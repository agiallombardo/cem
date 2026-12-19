-- EXAMPLE seed data: the units of sale and of measurement of a managed-endpoint business (core.unit) and the
-- conversions between them (core.unit_conversion). Edit it to match your organisation in a source checkout and
-- apply the pack with `cem db seed example`, or apply an edited copy through the header that `cem db seed example --print` writes. Idempotent: a unit or a conversion that exists is left alone.
-- (The baseline seeds only the unit 'each', which fits any installation, and is the default unit of an offering.)

INSERT INTO core.unit (unit_code, description) VALUES
	('endpoint', 'Endpoint: a workstation or a server. The unit of sale and of measurement'),
	('workstation', 'Workstation endpoint'),
	('server', 'Server endpoint'),
	('identity', 'Identity pulled from the customer IT environment')
ON CONFLICT (unit_code) DO NOTHING;

-- ON CONFLICT without a target also skips a row that overlaps an existing conversion (the table has a no-overlap
-- exclusion constraint), so a second run adds nothing.
INSERT INTO core.unit_conversion (offering_id, from_unit_code, to_unit_code, factor, valid_from, valid_to) VALUES
	(NULL, 'workstation', 'endpoint', 1.000000, '1900-01-01', NULL),
	(NULL, 'server', 'endpoint', 1.000000, '1900-01-01', NULL)
ON CONFLICT DO NOTHING;
