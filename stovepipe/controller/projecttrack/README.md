# Project tracking

Applies retained project facts in request admission order. Explicit results update
project summaries, including initially green projects. Broken results preserve the
current breakage's opening request and timestamp until a green result clears them.
For a completed incremental comparison, results cover the projects changed from
its green baseline. Previously broken projects absent from those results recover,
even when the repository still fails. Explicitly broken projects remain broken.
A green repository result recovers all remaining indexed broken projects.

## Processing

The refreshing pass reads recorded project results; the finalizing pass scans only
the broken-project index. Analysis completion without recorded results does not
establish absence-based recovery. Failed full builds do not establish it either.

Each delivery handles at most 200 projects, including an inclusive checkpoint
cursor. The cursor is saved after reading a summary and before its conditional
write. Retries revisit that project to repair the broken-project index before
advancing. A later request waits while the preceding checkpoint is unfinished.

Timestamps describe observed tracking transitions, not the original defect's onset.
Per-request facts remain unchanged. Repository-green recovery uses the current
request's result, not a potentially newer queue bookmark.

## Host requirements

Register one tracking job before build dispatch, in admission order, using the same
queue-version admission check as issue tracking. Subscribe with the single-message
configuration so a waiting request remains at its queue partition's head. Normal
processing waits for retained project-analysis completion. Retain requests, analysis
history, and source facts until tracking ends. Enable consumption only when paired
with recovery for failed tracking jobs.
