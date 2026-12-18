-- EXAMPLE seed data: the kinds of work a team does (core.team_function). Edit the rows to match your
-- organisation in a source checkout and apply the pack with `cem db seed example`, or apply an edited copy through the header that `cem db seed example --print` writes. Idempotent: a code that exists is left alone.

INSERT INTO core.team_function (code, name) VALUES
	('support', 'Support'),
	('soc', 'Security operations centre'),
	('customer_success', 'Customer success'),
	('operations', 'Operations'),
	('engineering', 'Engineering')
ON CONFLICT (code) DO NOTHING;
