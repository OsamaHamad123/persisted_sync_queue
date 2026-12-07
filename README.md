# persisted_sync_queue

[![CI](https://github.com/OsamaHamad123/persisted_sync_queue/actions/workflows/ci.yml/badge.svg)](https://github.com/OsamaHamad123/persisted_sync_queue/actions/workflows/ci.yml)
[![pub package](https://img.shields.io/pub/v/persisted_sync_queue.svg)](https://pub.dev/packages/persisted_sync_queue)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A backend-agnostic, **persisted operation queue** for offline-first Dart and
Flutter apps. Write to your local cache first, enqueue the server write, and
let the queue replay it **in order** when the backend is reachable: with
retry and backoff, idempotency keys, coalescing and dead letters. The queue
is stored in [Hive CE](https://pub.dev/packages/hive_ce), so nothing is lost
when the app is killed offline.

Extracted from the sync layer of [Daab](https://github.com/OsamaHamad123/yawmi),
where it replays writes to Supabase. The package itself knows nothing about
your backend: you give it one function that sends an operation.

## How it works

```
  UI action
      |
      v
+-------------+   1. optimistic write    +----------------------+
| your repo   | -----------------------> | local cache (Hive..) |
+-------------+                          +----------------------+
      |
      | 2. queue.enqueue(type, payload, coalesceKey: ...)
      v
+-----------------------------------------------------------+
| SyncQueue                                                 |
|   persisted in a QueueStore (HiveQueueStore by default)   |
|                                                           |
|   [op 41] -> [op 42] -> [op 43] ...   (ordered by seq)    |
+-----------------------------------------------------------+
      |
      | 3. flush(): on enqueue, timer, app resume, back online
      v
+-------------+        ok        -> removed from the queue
| SyncHandler | ---- transient   -> stays, retried with backoff + jitter
| (your API)  | ---- auth        -> onAuthError(), retried once
+-------------+ ---- permanent   -> moved to dead letters (retry/discard)
```

## Features

* **Survives app kill**: an operation is on disk before `enqueue` returns.
* **Strict order**: a persisted counter (never the wall clock) orders the
  queue; a failing operation blocks the ones behind it, so a delete never
  overtakes the update it follows.
* **Retry with exponential backoff and jitter**; transient errors never drop
  an operation.
* **Error classification**: transient / auth / permanent / unknown, with a
  pluggable classifier and an HTTP status helper.
* **Dead letters**: permanently rejected operations are kept so you can show,
  retry or discard them.
* **Idempotency keys**: every operation has a stable id across retries and
  restarts; enqueueing a key that is already pending is a no-op.
* **Coalescing**: ten offline edits of the same record cost one request.
* **Per-account queues** (optional): operations of a signed-out account are
  held until it signs back in, never sent with someone else's session.
* **Status streams**: `pendingCountChanges` and `statusChanges` for badges and
  "unsynced changes" banners.
* Pure Dart, works with Flutter on every platform. Bring your own storage by
  implementing `QueueStore`.

## Getting started

```yaml
dependencies:
  persisted_sync_queue: ^0.1.0
```

Initialise Hive first: `Hive.initFlutter()` (from `hive_ce_flutter`) in a
Flutter app, or `Hive.init(path)` in pure Dart.

## Usage

```dart
import 'package:persisted_sync_queue/persisted_sync_queue.dart';

final store = await HiveQueueStore.open();

final queue = SyncQueue(
  store: store,
  handler: (op) async {
    final res = await http.post(
      Uri.parse('https://api.example.com/${op.type}'),
      headers: {'Idempotency-Key': op.id},
      body: jsonEncode(op.payload),
    );
    if (res.statusCode >= 300) throw ApiError(res.statusCode);
  },
  classifyError: (e) => e is ApiError
      ? classifyHttpStatus(e.statusCode)
      : SyncErrorKind.transient, // socket errors, timeouts: retry
  onAuthError: () => auth.refreshSession(),
  ownerResolver: () => auth.currentUserId, // optional
);
queue.startPeriodic(); // flush every minute while the app runs

// In a repository: cache first, then enqueue.
await cache.put(todo.id, todo);
await queue.enqueue(
  'todos/upsert',
  todo.toJson(),
  coalesceKey: 'todo:${todo.id}', // newer edit replaces an unsent one
);

// When connectivity comes back or the app resumes:
await queue.flush(force: true);
```

### Showing sync state

```dart
StreamBuilder<int>(
  stream: queue.pendingCountChanges,
  initialData: queue.pendingCount,
  builder: (context, snap) =>
      Badge(label: Text('${snap.data}'), isLabelVisible: snap.data! > 0),
);

for (final dead in queue.deadLetters()) {
  // show dead.operation, dead.error; then:
  await queue.retryDeadLetter(dead.id); // or discardDeadLetter
}
```

### Merging server pulls

When you refresh the cache from the server, skip records that still have a
local edit in flight:

```dart
for (final row in serverRows) {
  if (queue.hasPending('todo:${row.id}')) continue;
  await cache.put(row.id, row);
}
```

### Error handling

Throw from your handler; the error is classified:

| Kind        | Examples                        | What the queue does                          |
| ----------- | ------------------------------- | -------------------------------------------- |
| `transient` | offline, timeout, 5xx, 429      | keeps it, backs off, retries forever         |
| `auth`      | 401, 403, expired token         | awaits `onAuthError`, retries once at once   |
| `permanent` | 400, 404, 409, 422              | moves it to dead letters, continues          |
| `unknown`   | anything not recognised         | retries up to `maxUnknownAttempts`, then dead |

Throw `SyncException.transient/auth/permanent(...)` to choose explicitly, or
pass `classifyError`. Tune timing with `RetryPolicy`.

### Encryption and custom storage

```dart
final store = await HiveQueueStore.open(
  encryptionCipher: HiveAesCipher(keyFromSecureStorage),
);
```

Anything else (SQLite, files) works by implementing the small `QueueStore`
interface; `InMemoryQueueStore` is provided for tests.

## Example

[`example/main.dart`](example/main.dart) runs the queue against a fake API
that starts offline, comes back online, and rejects an invalid write:

```
dart run example/main.dart
```

## License

MIT, see [LICENSE](LICENSE).
