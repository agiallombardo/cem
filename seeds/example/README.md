# Example seed data

CEM is a framework: the baseline seeds only the lookup rows that fit any installation. The files here are an
**example** of the rows an installation adds on top: copy them, edit them to match the organisation, and apply
them with `cem db seed example` (or `cem db seed example --print` to read the SQL first).

Every file is idempotent (`INSERT ... ON CONFLICT DO NOTHING`), so it can be applied twice. Files are applied in
name order. Nothing in the schema or the code needs these rows; the schema tests load them explicitly.

| File | Table | Rows |
| --- | --- | --- |
| `010_team_function.sql` | `core.team_function` | support, soc, customer_success, operations, engineering |
| `020_unit.sql` | `core.unit`, `core.unit_conversion` | endpoint, workstation, server, identity; workstation and server count as one endpoint |
| `030_cost_category.sql` | `fin.cost_category` | labor, license and infrastructure categories |
