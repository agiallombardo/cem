# dlt ingestion diagrams

How the eight dlt feeds run, and the states every ingest job goes through (configuration in [docs/ingestion-dlt.md](../../ingestion-dlt.md)):

| Source | Feeds (source object) | Load kind |
|---|---|---|
| Salesforce | `account`, `opportunity`, `opportunity_line` (OpportunityLineItem), `product` (Product2) | `full_compare` |
| ServiceNow | `ticket` (`incident`, configurable), `alert` (`em_alert`), `security_incident` (`sn_si_incident`), `mss_case` (`sn_customerservice_case`, configurable) | `delta` |

Drawn with [Archify](https://github.com/tt-a1i/archify) from the code, mainly
`src/cem/ingestion/staged.py`, `extract/`, `runner.py` and `jobs.py`, at commit `fd6a2b4`.

**All eight land in `landing` only, so no [Cube](../../../cube/README.md) business cube shows their records yet.**
Only its feed health cubes report on their runs.

The diagrams were drawn from reading the code; they were not checked against a live destination or
database.

Each diagram has a static `.svg`, an interactive `.html` (GitHub does not run HTML: download it and
open it in a browser) and its editable `.archify.json` source. Data flow arrows show data direction;
arrows in the [architecture diagrams](../architecture/README.md) point from the initiator. To re-render:

```
node <archify>/bin/archify.mjs finalize <type> <file>.archify.json <file>.html --repo-root . --json
node <archify>/bin/export-svg.mjs <file>.html <new-file>.svg light
```

## Data flow

[![Data flow](dataflow.svg)](dataflow.svg)

- Every feed stops in `landing`; nothing promotes them into `core` or `summary`.
- History gets only the keys that changed; bad rows go to `rejected_row`.
- After a `full_compare` pass, missing keys are marked deleted within a safety ratio; an empty, missing or incomplete load fails before any sweep.
- The extract stops at its time limit (`CEM_INGEST_STAGED_EXTRACT_TIMEOUT_S`, unset by default) or when the run stops; a stopped extract is never read as a load.

[Interactive HTML](dataflow.html) · [Source](dataflow.archify.json)

## One job, including resume

[![Run sequence](run-sequence.svg)](run-sequence.svg)

- Every page of a pass reads the load extracted on its first page; a restarted `full_compare` pass extracts again.
- A staged load that is gone, has a gap or ends early fails the run on any page, including the first.
- At finish, a `full_compare` sweep runs first in its own transactions; then the batch close, cursor and job end.
- An extract past its time limit fails the job at once, with no retry of its own; a cancel, pause, lost lease or shutdown during the extract stops it the same way.

[Interactive HTML](run-sequence.html) · [Source](run-sequence.archify.json)

## Job states

[![Job states](job-lifecycle.svg)](job-lifecycle.svg)

- A failed run, a retry and a reclaimed lease each cost an attempt; claiming, pausing, resuming, cancelling, deferring and releasing cost none.
- A pause or cancel on a running job is a request, honoured between pages; on a queued job (or a cancel on a paused one) it applies at once.
- A reclaimed lease can also end the job: failed when the attempts run out, or cancelled or paused by a pending request.
- A duplicate start merges into an equal queued job; it is not a state change.

[Interactive HTML](job-lifecycle.html) · [Source](job-lifecycle.archify.json)
