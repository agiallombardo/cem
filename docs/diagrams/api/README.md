# API diagrams

Drawn with [Archify](https://github.com/tt-a1i/archify) from the code at commit `fd6a2b4`, mainly
`src/cem/api/` and `src/cem/ingestion/service.py`. They were drawn from reading the code, not from a
live trace. For every route, see [the schema atlas](../../superpowers/specs/cem-schema-view.html#sec-api).

The diagram has a static `.svg`, an interactive `.html` (GitHub does not run HTML: download it and
open it in a browser) and its editable `.archify.json` source. To re-render:

```
node <archify>/bin/archify.mjs finalize sequence request-sequence.archify.json request-sequence.html --repo-root . --quality showcase --json
node <archify>/bin/export-svg.mjs request-sequence.html <new-file>.svg light
```

## One API call

[![One API call](request-sequence.svg)](request-sequence.svg)

- A read (`GET /customers/lookup`) runs one query in a UTC transaction that commits before the body is sent; no match is `200 []`.
- Starting a job (`POST /ingest/jobs`) inserts it queued (201) or merges into an equal queued job (200); a worker claims it later.
- A plain start writes no control-log row; only a merge that changes the job, and pause, resume and cancel, do.
- Every failure is `{error: {code, message, request_id}}`; denied keys are logged as `auth_denied` events, not database rows.

[Interactive HTML](request-sequence.html) · [Source](request-sequence.archify.json)
