# Architecture notes

## Ordering model

The reference router uses SHA-256 over the event key and maps the result to a fixed partition. Each partition has one worker task. This preserves submission order for messages routed to the same partition, while independent partitions run concurrently. It does not establish a global order across all messages.

## Identity model

The Orbistats adapter maps the documented outer message `id` to the inbox key and `data.orbistatsId` to the event routing key. The event key is not the message deduplication key: a single event can legitimately produce multiple messages.

## Checkpoint model

A REST feed cursor represents the next pull position. Persist it only after all messages in the retrieved batch have either committed to the inbox/projection or have been durably placed in the dead-letter store. A replayed batch is safe because inbox message IDs are unique.

## Scaling boundary

The demo uses in-process queues and SQLite. Multi-host deployments require a shared transactional store or broker, partition ownership/rebalancing, durable queue semantics, and coordinated checkpoint management. Do not treat this sample as a distributed lock service.
