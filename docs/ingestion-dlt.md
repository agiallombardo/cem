# dlt-staged loaders

Two feeds are read with [dlt](https://dlthub.com/docs) (`dlt==1.33.0`):

| Feed | Load kind | Lands in |
|---|---|---|
| `salesforce` / `account` | `full_compare` (every live account, then deletion detection) | `landing` |
| `servicenow` / `ticket` | `delta` (changes since the cursor, 5 minutes overlap) | `landing` |

The first page of a job extracts into the staging destination (dataset `dlt_raw`, one table per
feed). Every page then reads that one load back. Only allow-listed fields are staged
(`cem/ingestion/extract/feeds.py`). The loaders never use CEM's own database connection (the dlt
destination is configured separately; the local example points it at the compose PostgreSQL), and
backfill jobs are not supported.

## Staging destination

dlt resolves the destination from its own configuration; CEM names none. Install the driver for
the one you choose (none is a CEM dependency), then set it by environment variable or in
`.dlt/config.toml` / `.dlt/secrets.toml` in the working directory:

```
DESTINATION_TYPE=<type>
DESTINATION__<TYPE>__CREDENTIALS=<credentials>
```

`.dlt/` is listed in `.gitignore`, so `secrets.toml` is not committed. Keep it that way.

**Local Docker stack.** `.dlt/` and `.env` are not in the image. Copy `.env.ingest.example` to
`.env.ingest` (gitignored): the `worker` service reads it when it exists, with the compose PostgreSQL
as the destination; fill in the source settings, then recreate the worker. Put a value containing `$`
in single quotes. The long `env_file` form in `docker-compose.yml` needs Docker Compose 2.24+; with
podman-compose only 1.6.0 is verified. An older Docker Compose cannot parse the whole file, so
`make db-up` fails too.

The feeds must still be [registered](#register-the-source-systems-and-feeds): paste that SQL into
`docker compose exec postgres psql -U cem -d cem`. Only the worker has `.env.ingest`, so run a loader
there: `docker compose --profile app exec worker cem ingest run servicenow ticket`. These local
settings were checked with a fake record source only; no real Salesforce or ServiceNow run has been
made.

**The destination must be durable and shared by all workers.** A job can resume in another
process or on another host. A local file destination serves workers on one host only (a resume on
another host fails with "the staged load is gone"); an in-memory one does not survive the process. Loads older than 7 days are purged after a successful extract, so a job
paused for longer than that must be cancelled and started again.

### Index for SQL destinations

Every page filters one load and reads it in source order. After each successful extract CEM
creates the index `<source>_<entity>_load_seq` if it is missing. This is best-effort: a failure is
logged as `staging_index_failed` and the load goes on. On a SQL destination where that happens (no
`CREATE INDEX IF NOT EXISTS`, or no right to create indexes), create it once per table by hand:

```sql
CREATE INDEX salesforce_account_load_seq ON dlt_raw.salesforce_account (_dlt_load_id, row_seq);
CREATE INDEX servicenow_ticket_load_seq ON dlt_raw.servicenow_ticket (_dlt_load_id, row_seq);
```

Adjust to your dialect; skip it where the destination has no indexes.

### Adding a field to a feed

The stored staging schema is frozen. After a field is added to a feed's allow-list, every extract
fails, without retries, with "the staging schema must be migrated". To migrate, for that feed only:

1. Deploy the new version to all workers and let no job of the feed run.
2. In the destination, drop its table and its stored schema (adjust to your dialect):

   ```sql
   DROP TABLE dlt_raw.servicenow_ticket;
   DELETE FROM dlt_raw._dlt_version WHERE schema_name = 'servicenow_ticket';
   ```

3. Start a new job. It recreates the table with every column; create the index again if you made it
   by hand. A job that was paused inside an old load must be cancelled and started again.

## Required dlt settings

```
RUNTIME__DLTHUB_TELEMETRY=false
```

dlt sends telemetry to dltHub by default. CEM sets this itself before it first uses dlt, unless the
variable is already set; set it too for any other dlt process on the same host.

## Sources

Secrets come only from dlt configuration (never `CEM_` settings, never the repository).

| Setting | Meaning |
|---|---|
| `SOURCES__SALESFORCE__BASE_URL` | my-domain https URL |
| `SOURCES__SALESFORCE__ACCESS_TOKEN`, or `..__CLIENT_ID` and `..__CLIENT_SECRET` | credentials |
| `SOURCES__SALESFORCE__API_VERSION` | default `v62.0` |
| `SOURCES__SERVICENOW__BASE_URL` | instance https URL |
| `SOURCES__SERVICENOW__ACCESS_TOKEN`, or `..__USERNAME` and `..__PASSWORD` | credentials |
| `SOURCES__SERVICENOW__TABLE` | default `incident` |
| `SOURCES__SERVICENOW__PAGE_SIZE` | 1 to 10000, default 1000 |
| `SOURCES__<SOURCE>__MAX_PAGES` | page cap, default 100000 |

The ServiceNow integration user's time zone must be UTC.

### Source fields

Each feed reads the source product's standard fields. To fill a CEM name from another field, set:

| Setting | Source field name | CEM names (default field) |
|---|---|---|
| `SOURCES__SALESFORCE__ACCOUNT_FIELD_<CEM NAME>` | `[A-Za-z][A-Za-z0-9_]*` | `source_name` (`Name`), `source_parent_key` (`ParentId`) |
| `SOURCES__SERVICENOW__TICKET_FIELD_<CEM NAME>` | `[a-z0-9_]+` | `source_number` (`number`), `source_class` (`sys_class_name`), `source_status` (`state`), `source_severity` (`severity`), `source_priority` (`priority`), `source_company_key` (`company`), `opened_at` (`opened_at`), `resolved_at` (`resolved_at`), `closed_at` (`closed_at`) |

For example, `SOURCES__SERVICENOW__TICKET_FIELD_SOURCE_SEVERITY=u_severity`.

**A configured field must hold no free text and no personal data** (no description, notes, comments,
contact, caller, assignee, e-mail, phone or address). CEM checks only the form of the name, not what
the field holds.

- `source_key` and `source_updated_at` cannot be configured.
- Any other `account_field_*` / `ticket_field_*` setting (a misspelled or wrongly cased name, a
  fixed field, a CEM name not in the table) stops the run. An empty one is ignored. Names in
  `.dlt/*.toml` are lower case. Not checked: Docker secret files under `/run/secrets`, and single
  keys held in a dlt vault provider that have not been loaded.
- A field may fill only one CEM name. A badly formed or repeated name stops the run.
- `source_parent_key` must still hold a Salesforce ID, and `opened_at`, `resolved_at` and
  `closed_at` a timestamp; otherwise the row is rejected.
- ServiceNow ignores a field name it does not know, so a misspelled one arrives empty. Check the
  first load after a change.
- A change applies to records as they are next read. Accounts are all listed on every run; tickets
  already loaded and unchanged at the source keep their old values.

**dlt's requests are not under the service's per-source rate limits or concurrency cap.** Limit
them at the source (API user quota) and through the schedule.

## Adding your own source

An adopter adds a source without editing CEM, in a package of their own on the Python path:

1. Set `CEM_INGEST_SOURCE_MODULES` to comma-separated dotted module or package names (a package's
   direct submodules are imported too). They are imported at startup, after the built-ins; an import
   failure stops startup naming the module, and a feed registered twice names both registrants.
2. In that module, define a `FeedConfig`, a record source and a loader, and register both:

```python
from typing import ClassVar

from cem.ingestion.extract import FeedConfig, register_record_source
from cem.ingestion.registry import register
from cem.ingestion.staged import StagedLoader

ACME_WIDGET = FeedConfig(
    source="acme", entity="widget", key_field="source_key", updated_at_field="source_updated_at",
    allow=("source_key", "source_updated_at"),
    column_types={"source_key": "text", "source_updated_at": "timestamp"},
    sf_id_fields=(), local_time_fields={"source_updated_at": "UTC"},
)


def widgets(cfg, since, stop=None):  # `stop` is optional: take it to stop between pages
    for page in fetch_pages(since):  # your paging; call check_stop(stop) before each request
        yield from page  # dicts named after cfg.allow


register_record_source("acme", "widget", widgets)  # (source_system, entity, factory)


@register
class AcmeWidgetLoader(StagedLoader):
    source_system: ClassVar[str] = "acme"
    entity: ClassVar[str] = "widget"
    load_kind: ClassVar[str] = "delta"
    feed: ClassVar[FeedConfig] = ACME_WIDGET
```

`check_stop` and `ExtractStopped` are in `cem.ingestion.extract.stop`. A feed with no registered
record source is refused before dlt runs ("no record source is registered"). Register the source
system and feed in the database as for the shipped ones (below).

## Register the source systems and feeds

No migration seeds these rows. Run once, as a role that may write `core` and `landing`. Adjust
names, intervals and `record_url_template` to your installation.

```sql
BEGIN;
SET LOCAL TimeZone = 'UTC';
SET LOCAL DateStyle = 'ISO, MDY';
SET LOCAL cem.actor = 'operator:register-dlt-feeds';

-- key_format says how the keys of a system are compared when an id is looked up across systems: 'plain'
-- (case-insensitively, the default) or 'sf_id' (Salesforce-style ids, matched by their 15- and 18-character
-- forms). It is a property of the system, not of its code: set it on every system whose keys are such ids.
INSERT INTO core.source_system (code, name, domain, key_format) VALUES
  ('salesforce', 'Salesforce', 'crm', 'sf_id'),
  ('servicenow', 'ServiceNow', 'ticketing', 'plain')
ON CONFLICT (code) DO NOTHING;

INSERT INTO landing.feed
  (source_system_id, entity, description, lands_in, expected_interval, late_after, max_run_time)
SELECT s.source_system_id, f.entity, f.description, 'landing', f.expected_interval, f.late_after,
  f.max_run_time
FROM (VALUES
  ('salesforce', 'account', 'Salesforce accounts (full compare)',
   interval '1 day', interval '2 days', interval '4 hours'),
  ('servicenow', 'ticket', 'ServiceNow tickets (changes)',
   interval '15 minutes', interval '1 hour', interval '1 hour')
) AS f (code, entity, description, expected_interval, late_after, max_run_time)
JOIN core.source_system s USING (code)
ON CONFLICT (source_system_id, entity) DO NOTHING;

COMMIT;
```

## Running

Both feeds run as jobs, scheduled or started by hand:

```
cem ingest start salesforce account
cem ingest start servicenow ticket
```

`cem ingest run` (a manual job run in-process) works only for the ticket feed: `full_compare` needs a job.

A run fails without marking anything deleted when the Salesforce extract returns no records, or
when a staged load is missing or incomplete.

- The `salesforce` / `account` cursor may move backwards (the newest account was deleted). Nothing
  reads it: every run lists all accounts.
- Cancelling a job, losing the lease or shutting a worker down stops the extract thread too: the
  loader sets a stop flag, and the extract checks it between pages (the shipped sources) and
  between records (any source), then fails with `ExtractStopped`. It never ends quietly, so a load
  that was cut short is not recorded and cannot be read back as complete; a page already in flight
  at the source is still waited for (bounded by the HTTP timeouts). To bound a whole extract set
  `CEM_INGEST_STAGED_EXTRACT_TIMEOUT_S` (default unset: no limit; it is separate from
  `CEM_INGEST_HTTP_TOTAL_TIMEOUT_S`, which bounds one HTTP exchange). When it passes, the extract
  is stopped and the run fails at once, without a retry of its own. A scheduled feed is enqueued
  again after the scheduler's retry hold-off (`CEM_INGEST_RETRY_BASE_S` growing to
  `CEM_INGEST_RETRY_MAX_S`), so a source that never meets the deadline is still listed again, with
  backoff: raise the setting. dlt's normalize and load steps do not
  observe the flag, so a stop that arrives after the source is drained lets the thread finish
  writing an orphan load that is never read (no page token names it) and is purged after 7 days.

## Late feeds

The scheduler reads `landing.v_late_feed` (health `late`, `stuck`, `failing` or `never_loaded`) when
it starts and then every `CEM_INGEST_LATE_CHECK_INTERVAL_S` seconds (default 300; 0 turns it off;
`--once` checks once). The read has its own 30 second timeout and can never fail a tick. A feed that
enters the view is logged once as `feed_late` (ERROR; fields `source_system`, `entity`, `state`,
`overdue_s`, `error_code=feed_late`). One that leaves it has its current health read: `feed_recovered`
(INFO) only when it is `healthy`, otherwise `feed_left_late` (INFO, with the new `state`, or
`unknown` when it cannot be read), for example when the feed was paused, switched off or retired
while late. This is remembered in memory per scheduler process, so a restart reports the feeds that
are still late again, and a change of state inside the view is not logged. No text from the source
is logged. A failed or timed-out read is logged as `feed_late_check_failed` (WARNING) and the
scheduler goes on.
