# Project tracking

Applies retained project facts in request admission order. Explicit results update
project summaries, including initially green projects. Broken results preserve the
current breakage's opening request and timestamp until an explicit green result
clears them. Projects without a recorded result are left unchanged.

## Processing

Each delivery handles at most 200 projects, including an inclusive checkpoint
cursor. The cursor is saved after reading a summary and before its conditional
write. Retries revisit that project to repair the broken-project index before
advancing. A later request waits while the preceding checkpoint is unfinished.

Timestamps describe observed tracking transitions, not the original defect's onset.
Per-request facts remain unchanged.

## Host requirements

Register one tracking job before build dispatch, in admission order, using the same
queue-version admission check as issue tracking. Subscribe with the single-message
configuration so a waiting request remains at its queue partition's head. Normal
processing waits for retained project-analysis completion. Retain requests, analysis
history, and source facts until tracking ends. Enable consumption only when paired
with recovery for failed tracking jobs.
