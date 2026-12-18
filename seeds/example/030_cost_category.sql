-- EXAMPLE seed data: cost categories (fin.cost_category). Copy this file, edit the rows to match your organisation
-- and apply it with `cem db seed example`. Idempotent: a code that exists is left alone.
-- cost_class: 'operational' = people, 'goods' = licenses and infrastructure.

INSERT INTO fin.cost_category (code, name, cost_class) VALUES
	('analyst_labor', 'Analyst and support labor', 'operational'),
	('csm_labor', 'Customer success labor', 'operational'),
	('operations_labor', 'Operations labor', 'operational'),
	('license', 'Third-party licenses', 'goods'),
	('infrastructure', 'Infrastructure and hosting', 'goods'),
	('other_goods', 'Other cost of goods', 'goods')
ON CONFLICT (code) DO NOTHING;
