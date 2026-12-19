-- EXAMPLE seed data: cost categories (fin.cost_category). Edit the rows to match your organisation in a
-- source checkout and apply the pack with `cem db seed example`, or apply an edited copy through the header that `cem db seed example --print` writes. Entering costs needs at
-- least one row here (fin.cost_entry.cost_category refers to it). Idempotent: a code that exists is left alone.
-- cost_class: 'operational' = people, 'goods' = licenses and infrastructure.

INSERT INTO fin.cost_category (code, name, cost_class) VALUES
	('analyst_labor', 'Analyst and support labor', 'operational'),
	('csm_labor', 'Customer success labor', 'operational'),
	('operations_labor', 'Operations labor', 'operational'),
	('license', 'Third-party licenses', 'goods'),
	('infrastructure', 'Infrastructure and hosting', 'goods'),
	('other_goods', 'Other cost of goods', 'goods')
ON CONFLICT (code) DO NOTHING;
