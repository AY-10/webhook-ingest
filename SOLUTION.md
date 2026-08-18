# SOLUTION.md

## What was broken and why

**1. Race condition in event deduplication (duplicate records & inflated stats)**

The original code did `EventExists` → `InsertEvent` as two separate queries. Under concurrent duplicate deliveries, both requests see `exists = false` before either inserts, so both proceed — creating duplicate event rows and double-incrementing account stats. The `events` table also only had a non-unique INDEX on `event_id`, so the database couldn't prevent this.

**2. No transaction boundary (partial writes on failure)**

`InsertEvent`, `UpsertCall`, and `IncrementAccountStats` were three independent database calls. If the second or third failed, the event was already recorded but stats or call data were inconsistent. The in-memory cache was also updated regardless of database success.

**3. Stats cache data race (crash under concurrent requests)**

`Cache.Record()` read and wrote the map without holding the mutex, while `Get()` used `RLock`. Concurrent HTTP requests cause a fatal `concurrent map read and map write` panic.

**4. Recording goroutine used the HTTP request context**

`processRecording` received `r.Context()` via the `ctx` parameter. Once the handler returned 200 to the provider, the request context was cancelled, so `MarkRecordingProcessed` failed silently with `context canceled`. Recordings got stuck as unprocessed.

**5. Recording errors silently swallowed**

The `// TODO: handle` block discarded all errors from `processRecording`, making failures invisible in logs.

**6. No graceful shutdown for background work**

Recording goroutines were fire-and-forget. On deploy, `srv.Shutdown` waited for in-flight HTTP handlers but not for the goroutines they spawned, so recording work was killed mid-flight.

**7. Stats cache empty after restart**

`NewCache()` started empty. After a process restart, the stats endpoint returned zeros for every account until new webhooks arrived, even though Postgres had correct data.

## Deduplication strategy

I used `INSERT INTO events ... ON CONFLICT (event_id) DO NOTHING` inside a single database transaction that also performs the call upsert and stats increment. The `RowsAffected()` return tells us whether the event was new or duplicate — if zero rows were affected, it's a duplicate and we skip all further work.

This approach relies on a UNIQUE constraint on `events.event_id` (added in migration 002) rather than a check-then-insert pattern. The database enforces uniqueness atomically, making it safe against concurrent duplicate deliveries without application-level locking.

**Why not Redis?** The dedup guarantee must be durable — if the process crashes after acknowledging the webhook, the event must still be deduplicated on retry. Postgres already holds the events table and participates in the same transaction as the stats update. Adding Redis would introduce a second source of truth and a coordination problem (what if Redis says "new" but Postgres already has it?) with no performance benefit at this scale.

## What I would change at 10,000 webhooks/sec

The current single-Postgres-transaction-per-webhook approach hits connection pool and write throughput limits well before 10k/sec.

- **Batch writes**: Buffer incoming webhooks in memory or a Redis list, then flush to Postgres in batches using `COPY` or multi-row inserts. This cuts per-event transaction overhead dramatically.
- **Connection pool tuning**: Increase `DB_MAX_CONNS` and use PgBouncer in transaction mode in front of Postgres to multiplex connections efficiently.
- **Async processing via Kafka/SQS**: Decouple the HTTP acknowledgement from durable processing. The webhook handler publishes to a Kafka topic, and a separate consumer group writes to Postgres. This makes the HTTP path sub-millisecond and lets consumers scale horizontally.
- **Partitioning**: Partition the `events` table by time (e.g., daily) and the `account_stats` table by account_id hash to reduce index contention.
- **Horizontal scaling**: Run multiple app instances behind a load balancer. The UNIQUE constraint in Postgres handles dedup across instances. With Kafka, each partition is consumed by one instance, further reducing contention.
- **Observability**: Add Prometheus metrics for ingest latency, duplicate rate, queue depth, and recording processing time to identify bottlenecks before they become incidents.
