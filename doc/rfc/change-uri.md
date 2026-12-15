# Change URIs

A **Change URI** identifies one immutable source patch: a Pull Request pinned to its head commit, a Phabricator revision pinned to an uploaded diff, or a git ref pinned to a commit. A **Review URI** identifies the fully scoped review whose current patch can move over time. Both identify their provider instance and resource without queue configuration. The original Change URI is preserved byte-for-byte in the shared `Change` wire envelope (`api/base/change`), cross-domain queue payloads, storage keys and correlation values.

## Parsed identity

Every admitted SubmitQueue change has both identities. GitHub drops only the head SHA to derive `github://{host[:port]}/{org}/{repo}/pull/{pr}`; Phabricator drops only the diff ID to derive `phab://{host[:port]}/D{revision}`. Two patches of the same review have distinct Change URIs and the same Review URI; the same review number in another repository or provider instance is a different identity. A commit-only git change has no movable review, so its Review URI is exactly its original Change URI, including the commit; it is never grouped by ref.

`change.Change` is an untrusted URI-only envelope, not parsed identity. `change.ParseIdentities` validates the complete ordered stack through a registered provider's pure, local `URIParser` and returns immutable identities with a mandatory Review URI. The parser validates the original provider grammar, retains the original bytes, and derives the review without metadata, network calls or host-dependent routing. Unknown providers, malformed pins, duplicates and missing review identities fail closed; there is no generic commit-only fallback. Hosts adding a provider register its grammar and use the same registry for admission, materialization, exact Change URI lookup and retained-data migration. Metadata returned by a provider is not a replacement for the submitted identity.

SubmitQueue's shared Land controller validates before admission side effects, and its shared request-log materializer validates before projection or URI membership writes. This guarantee does not retroactively validate legacy stored envelopes or impose a new admission boundary on other domains; those boundaries still accept raw `Change` envelopes. Retained SubmitQueue data requires a validated migration before the new membership schema is used.

## Shape

Every change URI is an RFC 3986 URI of the form `scheme://{host[:port]}/{path}`, with a uniform division of labor:

- **scheme** — the provider *model*: how to parse the path and which change-provider implementation can resolve it. One scheme per model — deployment flavors of the same model (github.com vs. GitHub Enterprise) do **not** get their own schemes, because the flavor is derivable from the host and two spellings for one instance would break identity.
- **authority** — the provider *instance*: the `host[:port]` the change lives on. Mandatory.
- **path** — the change within that instance, pinned to an exact code state (head SHA or diff ID), so staleness is detectable by comparing the pin against the provider's current state.

## Formats

| Provider | Format | Example |
|---|---|---|
| GitHub PR | `github://{host[:port]}/{org}/{repo}/pull/{pr}/{head_sha}` | `github://github.example.com/team/repo/pull/123/c3a4…89ab` |
| Phabricator Diff | `phab://{host[:port]}/D{revision}/{diff}` | `phab://phabricator.example.com/D12345/67890` |
| git ref/commit | `git://{host[:port]}/{repo}/{ref}/{sha}` | `git://git.example.com:9418/team/mono/refs%2Fheads%2Fmain/c3a4…89ab` |

Path rules per provider:

- **GitHub** — `{org}` may be a nested path (`uber/frontend`); the literal `pull` segment separates it from the PR number, mirroring the real PR URL layout so URIs are built by substitution, not reshaping. `{head_sha}` is the PR's head commit at submission time.
- **Phabricator** — `D{revision}` is the logical review (stable across updates); `{diff}` is the uploaded patch version that pins the exact code state, analogous to GitHub's head SHA. Both are positive integers without leading zeros.
- **git** — `{repo}` is the repository path on the remote and may contain slashes; `{ref}` is a fully-qualified git ref (`refs/heads/main`, `refs/tags/v1.0`), percent-encoded so it occupies a single path segment; `{sha}` is a commit that ref has pointed to.

## Canonical form

URIs are compared as opaque strings everywhere (primary keys, claim lookups, staleness checks), so exactly one spelling per change is valid. Parsers **validate the canonical form and reject everything else — they never normalize**, because normalization applied at one entry point and skipped at another lets two spellings of one change into the system.

- **Host** — required, non-empty, lowercase (DNS is case-insensitive, so case variants would alias one instance into many identities). Uppercase is rejected, not folded.
- **Port** — optional, digits only, verbatim when present. Custom schemes have no registered default port, so there is nothing to strip; omit it unless the backend listens on a non-standard one.
- **Commit SHAs** — the full 40-character lowercase hex form. Abbreviated or uppercase SHAs are rejected, not expanded or folded.
- **All other path segments** — verbatim. Org, repo, and ref segments live in namespaces that are case-sensitive (git refs, repository paths on a git remote) or provider-canonical (GitHub resolves org/repo case-insensitively, but each repo has one canonical casing and uppercase is legal — the parser cannot know which). Folding their case would silently point the identity at a different resource; canonical casing here is the provider's to enforce, at the point where the provider is consulted.
- **Original bytes** — parsed identity always retains the submitted Change URI byte-for-byte. Provider-supported query decorations do not replace its patch pin or enter the derived GitHub/Phabricator Review URI. The commit-only git grammar accepts no query or fragment and is exactly the grammar used by the git change provider and merger; parsing and serializing its pin yields the original bytes. A test-only provider does not broaden the production git grammar.

Parsing is delegated to `net/url`, which handles `host:port` splitting, bracketed IPv6 hosts, and percent-encoding correctly.

## Rejected alternatives

- **Host out-of-band in queue config.** Conflates identity with routing: the meaning of a stored primary-key value must not depend on deployment wiring, and the shared contract must be interpretable by every domain that imports it.
- **Per-flavor schemes** (`ghe://`, `ghes://`). Redundant with the authority, and an open-ended enum baked into parsers and routing — a new instance should be configuration, not code. The flavors share one PR model and one API surface; what does differ per instance (API base path, version skew) is wiring config on the client for that host, never identifier grammar.
- **The provider's web URL as identity** (`https://github.com/uber/repo/pull/123`). Human-facing URLs don't uniformly pin the code state, vary with provider UI cosmetics, and hand our identity grammar to a third party. Custom schemes keep the grammar strict and ours.
