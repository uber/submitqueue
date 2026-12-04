# Current project state

Project analysis materializes each retained project fact into a versioned summary.
The latest source request determines the result. An older green fact can still
advance the project's recovery boundary; it cannot replace a newer broken result.

Only broken facts receive immutable request-ordered failure references. Reading
one entry after the recovery boundary finds the retained period's real opening,
even when results arrive out of order. Healthy facts need no separate history.
Retries repair projections without rerunning providers or changing source facts.

Repository green is a queue bookmark, not a synthetic project fact. Consumers
ignore results at or before that bookmark. If it advances past a stored period's
opening while a newer failure remains active, read the first project failure
after the bookmark to obtain the current opening and its timestamp. No recovery
sweep or per-project rewrite is required.

Broken references are ordered by latest source request, not period opening.
Readers start after the queue's last-green bookmark and verify each candidate's
source and degree against its summary. Writers ensure the current reference
before deleting a known previous key. Retries repair current membership;
interrupted cleanup can leave stale candidates, which readers must reject.
