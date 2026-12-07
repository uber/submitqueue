# Periodic metrics controller

`NewController` creates a controller for one injected `Task`, topic, and consumer group.
The controller owns message validation, the selected per-queue observation deadline, and
postponing the delivery to target the selected cadence. Observations default to a
45-second timeout; cadence is configured independently for each task. The task's `Observe`
method owns reading its dependencies and emitting its metrics.

`PeriodicMetrics` is deliberately a common trigger, not a queue-health result or
a task-specific command. Its `queue_name` identifies the queue to observe; the
topic's controller registration selects the injected task. The protobuf declares
the allowed topic bindings explicitly. There is no task-kind dispatcher or
fan-out to every task on each delivery.

Different tasks use separately registered instances of this same controller
implementation, each with its own topic, recurring delivery, partition ownership,
and observation context. A slow task therefore does not consume another
registration's deadline or block its partition.

`Schedule` seeds one durable delivery per task topic and queue at startup.
Replicas share that identity and hold the same delivery between observations.
Observation failures are logged and held for the next fresh sample; shutdown
cancellation returns an error instead. A worker crash can cause a repeat sample.

The queue-health task, topic, and message ID are named `queuehealthmetrics`.
Its consumer group is `stovepipe-queuehealthmetrics`, and it is partitioned by queue.
See [queue-health metrics](../queuehealthmetrics/README.md) for its observations.

The open-issue task uses topic and message ID `openissuemetrics`, with consumer group
`stovepipe-openissuemetrics`. It is also partitioned by queue, independently within
its own topic. See [open-issue metrics](../openissuemetrics/README.md).

The broken-project task uses topic and message ID `brokenprojectmetrics`, with
consumer group `stovepipe-brokenprojectmetrics`. See
[broken-project metrics](../brokenprojectmetrics/README.md).
