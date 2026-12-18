# Example seed data

CEM is a framework: the baseline seeds only the lookup rows that fit any installation. The files here are an
**example** of the rows an installation adds on top. `cem db seed example` applies exactly the files in this directory
(it reads no other path), so to use your own rows edit the files in a source checkout, or copy them, edit them and apply
your copy with `psql -f`. `cem db seed example --print` writes the SQL, to read it first or to pipe it into `psql` (the script is one transaction that sets the UTC session and the audit
actor `cli/psql` first, so it works on a server whose default time zone is not UTC; edit the actor line if you want another).

Every file is idempotent (`INSERT ... ON CONFLICT DO NOTHING`), so it can be applied twice. Files are applied in
name order. Nothing needs these rows to start, with one exception: entering costs (`fin.cost_entry`) needs at least one
`fin.cost_category` row, and the pack provides examples. The schema tests that use these rows load them explicitly.

| File | Table | Rows |
| --- | --- | --- |
| `010_team_function.sql` | `core.team_function` | support, soc, customer_success, operations, engineering |
| `020_unit.sql` | `core.unit`, `core.unit_conversion` | endpoint, workstation, server, identity; workstation and server count as one endpoint |
| `030_cost_category.sql` | `fin.cost_category` | labor, license and infrastructure categories |
