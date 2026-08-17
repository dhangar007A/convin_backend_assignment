# Solution

The service treated “we have seen this event” as an application check rather than a database fact. Ingest looked up `event_id`, then inserted the event, upserted the call, and incremented `account_stats` as three separate statements. `events.event_id` was only indexed, not unique, so two overlapping deliveries of the same webhook could both observe a miss and both commit. That is why the dashboard showed duplicate events and why call-counts drifted above the real number of calls.

The in-memory stats cache made the same class of mistake: `Get` took a read lock, but `Record` mutated the map with no lock at all. Under concurrent ingest the hot path could lose updates or race the map. Worse, every process started with an empty cache even though `account_stats` survived in Postgres, so a deploy made `/accounts/{id}/stats` look empty until new traffic arrived.

Recordings failed for a different reason. Processing is supposed to continue after the 200, but the goroutine inherited `r.Context()`. That context is cancelled when the handler returns, and the 50ms of simulated work guaranteed the cancel happened first. `MarkRecordingProcessed` then failed, the error was dropped on a `TODO`, and nothing was logged. Shutdown only drained HTTP handlers, not those goroutines, and startup never looked for `recording_processed = false`. An acknowledged recording that was still in flight simply vanished on deploy.

The fix keeps Postgres as the source of truth. A unique constraint on `event_id` plus one transaction (`ApplyEvent`) makes “first delivery vs duplicate” atomic with the call row and the durable aggregate. Duplicates return 200 and do no extra work. The cache is write-locked, replaced from `account_stats` on `Start`, and recording work runs on a service-owned context, tracked with a `WaitGroup`, logged on failure, waited for on shutdown, and re-queued from leftover `calls` rows after restart.

## Why Postgres, not Redis, for dedup

Events, calls, and aggregates already live in Postgres. The idempotency decision has to protect those writes, so the unique key and the writes belong in the same commit. A Redis `SETNX` token would be a second source of truth. If Redis said “already processed” and the Postgres transaction failed, a retry would be dropped forever. If Postgres committed and the Redis write failed, the next retry would double-count. Closing those windows needs TTLs, compensation, and recovery that this service does not need. Redis can still sit in front later as a cache or a queue; it should not be the authority for “have we ingested this event?”

## If this had to do 10,000 webhooks/sec

Keep the HTTP path to a small durable transaction and move recording work off the request goroutine onto an outbox or queue with a bounded worker pool. Unbounded `go` per recording will not survive that load. If `account_stats` row contention shows up, aggregate asynchronously or partition by account. Measure pool size, unique-conflict rate, queue depth, and processing latency, and apply backpressure when the queue grows instead of accepting unlimited work. This take-home is not that system; it is the correctness core those pieces would sit on.
