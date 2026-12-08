# Project tracking

Per-project updates maintain a project's latest summary and broken-index entry.
Broken results preserve the opening request and timestamp until a green result
clears them. Initially green projects are recorded too.

Before writing a summary, save the project cursor conditionally after reading the
summary. A retry repairs that project's index before advancing. Summary versions
and conditional index writes protect newer state from delayed writes.

Timestamps describe observed transitions, not the original defect's onset.
Request ordering, batching, and queue consumption are separate from these updates.
