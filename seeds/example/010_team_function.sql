-- EXAMPLE seed data: the kinds of work a team does (core.team_function). Copy this file, edit the rows to match
-- your organisation and apply it with `cem db seed example`. Idempotent: a code that exists is left alone.

INSERT INTO core.team_function (code, name) VALUES
	('support', 'Support'),
	('soc', 'Security operations centre'),
	('customer_success', 'Customer success'),
	('operations', 'Operations'),
	('engineering', 'Engineering')
ON CONFLICT (code) DO NOTHING;
