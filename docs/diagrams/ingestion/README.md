# dlt ingestion diagrams

How the eight dlt feeds run (configuration in [docs/ingestion-dlt.md](../../ingestion-dlt.md)):

| Source | Feeds (source object) | Load kind |
|---|---|---|
| Salesforce | `account`, `opportunity`, `opportunity_line` (OpportunityLineItem), `product` (Product2) | `full_compare` |
| ServiceNow | `ticket` (`incident`, configurable), `alert` (`em_alert`), `security_incident` (`sn_si_incident`), `mss_case` (`sn_customerservice_case`, configurable) | `delta` |

Drawn with [Archify](https://github.com/tt-a1i/archify) from the code, mainly
`src/cem/ingestion/staged.py`, `extract/` and `runner.py` (data flow at commit `e4c6f5b`, run sequence
at `98931c6`).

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

[Interactive HTML](dataflow.html) · [Source](dataflow.archify.json)

## One job, including resume

[![Run sequence](run-sequence.svg)](run-sequence.svg)

- Every page of a pass reads the load extracted on its first page; a restarted `full_compare` pass extracts again.
- A staged load that is gone, has a gap or ends early fails the run on any page, including the first.
- At finish, a `full_compare` sweep runs first in its own transactions; then the batch close, cursor and job end.

[Interactive HTML](run-sequence.html) · [Source](run-sequence.archify.json)
