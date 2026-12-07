## 0.1.0

* Initial release, extracted and generalised from the offline-first sync
  layer of the Daab app.
* `SyncQueue`: persisted, ordered replay with exponential backoff and
  jitter, error classification (transient / auth / permanent / unknown),
  dead letters with retry and discard, idempotency keys, coalescing,
  per-account holding, status and pending-count streams.
* `QueueStore` interface with `HiveQueueStore` (Hive CE, optional
  encryption) and `InMemoryQueueStore`.
