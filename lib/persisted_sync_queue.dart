/// A backend-agnostic, persisted operation queue for offline-first apps.
///
/// Enqueue writes while offline, persist them (Hive CE by default), and
/// replay them in order when the backend is reachable, with retry and
/// backoff, idempotency keys, coalescing and dead letters.
///
/// ```dart
/// final store = await HiveQueueStore.open();
/// final queue = SyncQueue(
///   store: store,
///   handler: (op) => api.send(op.type, op.payload, idempotencyKey: op.id),
/// );
/// await queue.enqueue('todo.upsert', {'id': 't1', 'title': 'Milk'},
///     coalesceKey: 'todo:t1');
/// ```
library;

export 'src/hive_queue_store.dart';
export 'src/queue_store.dart';
export 'src/retry_policy.dart';
export 'src/sync_error.dart';
export 'src/sync_operation.dart';
export 'src/sync_queue.dart';
