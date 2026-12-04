# Repair execution

A host registers a concurrency-safe [`RepairExecutor`](fixer.go) under a stable ID for each queue. `Submit` receives a batch of issue openings. Return the backend fix ID for each accepted item (several items can share it), or a skip reason for a deliberate skip. Return known receipts even alongside an error. A successful response must cover every input; items omitted alongside an error remain pending; deduplicate backend work by opening when a retry brings a different batch.

To expose published or reused changes, implement `ReportTracker` on the same executor and have its backend send `RecordFixReport`. [Fix tracking](../../../doc/rfc/stovepipe/fix-tracking.md) walks through registration, multi-phase callbacks, backend verification, and the request history a user sees. An executor that only implements submission does not have to send callbacks.
