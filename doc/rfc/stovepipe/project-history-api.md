# Project history API

Project history scans acceptance-ordered entries identifying requests with recorded observations. Omitting the project includes all observed projects; supplying a project selects it exactly. Results follow descending acceptance time and bytewise request ID, then ascending bytewise project ID within a request. The original project log supplies each observation's payload; its timestamp is preserved, not used for ordering.

The acceptance window is inclusive at the lower bound and exclusive at the upper bound. Omitted bounds resolve to zero and server now on the first page and remain pinned in continuations. Pages default to 50 observations, with a maximum of 200. Each call examines at most 200 matching requests and 200 observations. Batches read one extra entry to detect more results without consuming it. Opaque continuations bind the queue, project filter, and window, advance after examined entries, and can resume within a request. Page size may change between calls.

Coverage is limited to retained ordering entries and project logs. Missing logs can produce empty pages with continuations; only an empty continuation ends the observed range. Pages are live rather than snapshots, so restart the window to discover observations added behind the cursor.
