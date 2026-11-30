# GraphQL

Everything in [SKILL.md](../SKILL.md) still applies: contract table per operation, tenant from the credential, bounded lists, idempotency, uniform errors.

**Is it needed?** If callers fetch a few fixed shapes, REST with good resources is simpler to cache, rate-limit and secure. Use GraphQL when many clients need different slices of one graph.

## Schema

- Nullability is a promise. Make a field non-null only if it can never fail to resolve; one failing non-null field nulls its parent.
- Mutations take one `input` and return a payload with the object and typed user errors (`errors: [{code, field, message}]`). Use the top-level `errors` array only for unexpected failures.
- Mutations that cost something take an idempotency key argument and follow the SKILL.md retry rules.
- Lists are connections (`edges`, `node`, `cursor`, `pageInfo`) with `first` capped and a cursor bound to sort and filters.

## Resolvers

- **DataLoader per request**, created in the request context. Never share one across users: its cache leaks data between tenants.
- **Authorize in the domain layer, per node,** not only in the top resolver. Nested fields and alternate paths (`order.customer.orders`) reach the same objects.

## Limits (all required)

- Depth, complexity (cost per field), alias count, batch size (queries per HTTP request).
- Page-size caps counted **multiplicatively**: `first: 100` inside `first: 100` is 10,000 nodes.
- Introspection is not a security boundary; disabling it hides nothing. Authorize the data.
- First-party clients: persisted queries with an allow-list.
- Timeouts per operation.

## Transport

- Use `application/graphql-response+json` (GraphQL over HTTP): a request that fails before execution gets a real 4xx, not 200 with errors.
- GET and multipart uploads need CSRF protection (require a non-simple header or content type).
- One error mask: unexpected exceptions return a generic message and `request_id`; never stack traces or SQL.

## Evolution

- No version. Add fields; mark old ones `@deprecated(reason: ...)`; remove at zero use ([evolution.md](evolution.md)).
- Output field non-null to nullable: breaking. Input field nullable to non-null (or adding a required argument): breaking.
- Adding an enum value or union member breaks closed clients.
