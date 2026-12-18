# Architecture diagrams

How CEM is put together and the two ways to run it. Drawn with
[Archify](https://github.com/tt-a1i/archify) from the code at commit `6e8abf9`. They were drawn from
reading the code and configuration; the Azure one has **not** been checked against a live deployment.

For how the dlt feeds run, see [the ingestion diagrams](../ingestion/README.md). For the database
tables, see [the schema atlas](../../superpowers/specs/cem-schema-view.html).

Each diagram has a static `.svg`, an interactive `.html` (GitHub does not run HTML: download it and
open it in a browser) and its editable `.archify.json` source. To re-render:

```
node <archify>/bin/archify.mjs finalize architecture <file>.archify.json <file>.html --repo-root . --json
node <archify>/bin/export-svg.mjs <file>.html <new-file>.svg light
```

## System overview

[![System overview](system.svg)](system.svg)

[Interactive HTML](system.html) · [Source](system.archify.json)

## Azure App Service

The deployment. Steps: [deploy guide](../../deploy-azure-app-service.md).

[![Azure App Service](azure.svg)](azure.svg)

[Interactive HTML](azure.html) · [Source](azure.archify.json)

## Local stack

`docker compose --profile app up --build`. Not used for deployment.

[![Local stack](local.svg)](local.svg)

[Interactive HTML](local.html) · [Source](local.archify.json)
