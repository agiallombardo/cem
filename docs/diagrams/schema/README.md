# Schema diagrams

Every column of the main table groups, drawn with [Archify](https://github.com/tt-a1i/archify) from
`migrations/sql/0001_baseline.sql` and the `0002` review fixes, as if every migration were applied,
at commit `fd6a2b4`. For what each table is for and the key-only diagrams of every domain, see
[the schema atlas](../../superpowers/specs/cem-schema-view.html).

How to read them:

- A line joins two drawn tables by a foreign key. A foreign key to a table outside the diagram has
  no line and no `fk` mark; a card (or, in landing and ingest, the column type) names the table.
- A self-reference (for example `customer.merged_into`) is marked `fk` but has no line; a card lists them.
- Partitioned tables are drawn once, as the parent; their yearly or per-job partitions are not.
- Exclusion and `CHECK` constraints are not drawn; the cards name the ones that matter.

Each diagram has a static `.svg`, an interactive `.html` (GitHub does not run HTML: download it and
open it in a browser) and its editable `.archify.json` source. To re-render:

```
node <archify>/bin/archify.mjs finalize erd <file>.archify.json <file>.html --repo-root . --quality standard --json
node <archify>/bin/export-svg.mjs <file>.html <new-file>.svg light
```

## Customers and identity

[![Customers and identity](customers.svg)](customers.svg)

- `customer` is the neutral record; every source ID is a `source_identity` linked to it through `identity_link`.
- `cutover_refresh_request` has no key to `customer` or `cutover_refresh_xact`; it pairs with the latter only by `queued_xid` (dashed).

[Interactive HTML](customers.html) · [Source](customers.archify.json)

## Products and deals

[![Products and deals](products.svg)](products.svg)

- An offering belongs to a product family; SKUs map to offerings over time through `sku_offering_map`, and product text from tickets and alerts through `product_map`.
- `fin.sold_line_price` shares its key with `sold_line`, one to one.

[Interactive HTML](products.html) · [Source](products.archify.json)

## Tickets and alerts

[![Tickets and alerts](tickets-alerts.svg)](tickets-alerts.svg)

- `alert` and `alert_step` are partitioned by year; their keys include the partition column.
- `ticket.chain_root_ticket_id` is set by a trigger and has no foreign key, unlike the other ticket self-links.

[Interactive HTML](tickets-alerts.html) · [Source](tickets-alerts.archify.json)

## Landing and ingest service

[![Landing and ingest service](landing-ingest.svg)](landing-ingest.svg)

- `source_record` has no foreign key to `feed`; it is tied to its load by `load_batch_id`.
- `parity_pair` and `full_compare_seen` are unlogged scratch tables with no foreign keys.

[Interactive HTML](landing-ingest.html) · [Source](landing-ingest.archify.json)
