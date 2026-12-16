# Project tracking

Applies retained project facts in request admission order. Explicit results update
project summaries, including initially green projects. Broken results preserve the
current breakage's opening request and timestamp until a green result clears them.
For a completed incremental comparison, results cover the projects changed from
its green baseline. Previously broken projects absent from those results recover,
even when the repository still fails. Explicitly broken projects remain broken.
A green repository result recovers all remaining indexed broken projects.

## Processing and recovery

The refreshing pass reads recorded project results; the finalizing pass scans only
the broken-project index. Analysis completion without recorded results does not
establish absence-based recovery. Failed full builds do not establish it either.

Each delivery handles at most 200 projects, including an inclusive checkpoint
cursor. The cursor is saved after reading a summary and before its conditional
write. Retries revisit that project to repair the broken-project index before
advancing. DLQ recovery completes the cursor's retained observation, fences its summary,
repairs the index, and marks the request abandoned without scanning the rest.
When no observation was retained yet, recovery uses the cursor's source evidence
before allowing the next request to advance.

Timestamps describe observed tracking state, not the original defect's onset.
Per-request facts remain unchanged. Recovery does not consult a newer queue bookmark.

## Host requirements

Process registers one tracking job before build dispatch, using the same queue-version
admission check as issue tracking. The reference host registers both controllers
and uses a single-message subscription so a waiting request remains at its queue
partition's head. Normal
processing waits for retained project-analysis completion; abandoned analysis goes
through recovery. Pair the primary consumer with unlimited-retry, always-retryable
recovery. Retain requests, analysis history, source facts, and cursor observations until tracking ends.

## Degree history

Each processed project retains one immutable degree observation per request, including unchanged green or broken degrees. The observation records its source, first-retained timestamp, and associated breakage opening. It and its acceptance-ordered entries are persisted before the summary; normal processing and recovery reuse the original observation to repair incomplete writes. A green observation retains the prior opening even though the summary clears it. No event labels are recorded or derived.

Recovery seals the cursor's observation key before abandoning the request, so a paused writer cannot create different history after later requests advance. Only that cursor is completed; unvisited projects receive no observations. Existing orphan index entries are repaired without inventing project history. The history table must exist before these controllers are deployed; older requests are not backfilled.

## Lifecycle metrics

Metrics under `projecttrack_controller.project_lifecycle` carry the queue tag:

| Metric | Type | Value |
| --- | --- | --- |
| `broke` | Counter | New broken periods, including breaking again after recovery |
| `recovered` | Counter | Broken-to-green transitions, tagged by recovery reason |
| `time_to_recovery` | Histogram | Observed time from the current breakage's start to recovery |

State sources are `project_fact` (an explicit green or broken project fact), `baseline_unchanged` (absence from a completed incremental comparison), and `repository_green` (a successful repository build). The reason tag applies only to the recovery counter.

Initially green projects and changes between broken degrees emit no transition.
Recovery durations use 1-minute through 30-day buckets, with overflow; clock skew
is clamped to zero.

Accepted summary writes emit samples, including cursor creation during DLQ cleanup.
Retries, index repairs, and version fences do not repeat them. Emission is best-effort:
a crash or ambiguous storage response between persistence and emission can lose a sample.

The `projecttrack_controller.process.tracking_delay` histogram measures time from retained analysis completion to successful tracking completion, including ordering waits and all batches. It uses the standard long-latency buckets. Skipped or abandoned requests and missing analysis timestamps emit no sample; completed redeliveries do not repeat samples. Like lifecycle observations, emission is best-effort after persistence.
