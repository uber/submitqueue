# GitHub API conventions

The parts of a GitHub API request that every direct caller would otherwise repeat:

- `SetRESTHeaders` sets the JSON media type and pins the REST API version (`Version`), so every REST caller moves to a new version together. Pass it as `platform/http.SendRequest`'s `setHeaders`.
- `QueryGraphQL` posts a `GraphQLRequest` to `/graphql` and decodes the response's `data` into the caller's type. A non-200 reply is a `platform/http.StatusError`, so `platform/errs/http` classifies it like any other HTTP failure; a 200 reply that carries GraphQL errors fails even when it also carries data.

This package is not a client. Each caller keeps its own `*http.Client` (API root from `platform/http.BaseURLTransport`, auth from a transport) and its own typed requests and responses, and decides what a missing resource means for it.

`QueryGraphQL` preserves recognized throttling as `RateLimitError`, including HTTP 200 GraphQL `RATE_LIMITED` errors, secondary-limit errors, and HTTP 429. HTTP 403 requires rate-limit evidence; ordinary permission failures remain HTTP errors. Its retry deadline honors `Retry-After` and, when remaining quota is zero, `X-RateLimit-Reset`, taking the later deadline when both apply. Missing, malformed, or expired deadlines use a one-minute cooldown, following [GitHub's guidance](https://docs.github.com/en/graphql/overview/rate-limits-and-query-limits-for-the-graphql-api#exceeding-the-rate-limit). The original error remains available through `Unwrap`.

Hosts register `platform/errs/github.Classifier` before the generic HTTP classifier to classify these errors as retryable dependencies. SubmitQueue's orchestrator does this for its GitHub change provider and validator. REST clients are not changed by this GraphQL-specific handling.

Its Phabricator counterpart, `platform/conduit`, does hold a client, because Conduit reads the API token from the request body, where a transport cannot add it.

## Who uses it

- `platform/githubactions` and `runway/extension/merger/github` (REST)
- `submitqueue/extension/changeprovider/github` and `submitqueue/extension/validator/github` (GraphQL)
- `test/testutil/githubtestrepo` (REST)
