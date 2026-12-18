# dlt ingestion diagrams

How the two dlt feeds run: `salesforce` / `account` and `servicenow` / `ticket`
(configuration in [docs/ingestion-dlt.md](../../ingestion-dlt.md)). Drawn with
[Archify](https://github.com/tt-a1i/archify) from the code at commit `4a387c4`, mainly
`src/cem/ingestion/staged.py`, `extract/staging.py` and `runner.py`.

**Both feeds land in `landing` only, so [Cube](../../../cube/README.md) shows no data for them yet.**
Only its feed health cubes report on their runs.

The diagrams were drawn from reading the code; they were not checked against a live destination or
database.

Each diagram has a static `.svg`, an interactive `.html` (GitHub does not run HTML: download it and
open it in a browser) and its editable `.archify.json` source. To re-render:

```
node <archify>/bin/archify.mjs finalize <type> <file>.archify.json <file>.html --repo-root . --json
node <archify>/bin/export-svg.mjs <file>.html <new-file>.svg light
```

## Data flow

[![Data flow](dataflow.svg)](dataflow.svg)

[Interactive HTML](dataflow.html) · [Source](dataflow.archify.json)

## One job, including resume

[![Run sequence](run-sequence.svg)](run-sequence.svg)

[Interactive HTML](run-sequence.html) · [Source](run-sequence.archify.json)
