// A console app that shows the queue at work against a fake backend that is
// offline at first, comes back online, and rejects one bad write.
//
// Run it with: dart run example/main.dart
import 'dart:async';
import 'dart:io';

import 'package:hive_ce/hive_ce.dart';
import 'package:persisted_sync_queue/persisted_sync_queue.dart';

/// A pretend REST API. Remembers idempotency keys, like a real backend
/// should, so a replayed request is applied only once.
class FakeTodoApi {
  bool online = false;
  final Map<String, String> todos = {};
  final Set<String> _seenKeys = {};

  Future<void> send(SyncOperation op) async {
    await Future<void>.delayed(const Duration(milliseconds: 50));
    if (!online) throw TimeoutException('no network');
    if (!_seenKeys.add(op.id)) return; // already applied: ignore the replay
    final id = op.payload['id']! as String;
    switch (op.type) {
      case 'todo.upsert':
        final title = op.payload['title'] as String? ?? '';
        if (title.isEmpty) {
          throw const SyncException.permanent('422: title is required');
        }
        todos[id] = title;
      case 'todo.delete':
        todos.remove(id);
      default:
        throw SyncException.permanent('unknown operation ${op.type}');
    }
  }
}

Future<void> main() async {
  final dir = await Directory.systemTemp.createTemp('sync_queue_example');
  Hive.init(dir.path);
  final store = await HiveQueueStore.open();

  final api = FakeTodoApi();
  final queue = SyncQueue(
    store: store,
    handler: api.send,
    retryPolicy: const RetryPolicy(
      minBackoff: Duration(milliseconds: 200),
      maxBackoff: Duration(seconds: 1),
    ),
  );
  final sub =
      queue.pendingCountChanges.listen((n) => stdout.writeln('  pending: $n'));

  stdout.writeln('Offline: editing todos...');
  await queue.enqueue('todo.upsert', {'id': '1', 'title': 'Buy milk'},
      coalesceKey: 'todo:1');
  await queue.enqueue('todo.upsert', {'id': '1', 'title': 'Buy oat milk'},
      coalesceKey: 'todo:1'); // replaces the previous, still-pending edit
  await queue.enqueue('todo.upsert', {'id': '2', 'title': 'Call mum'},
      coalesceKey: 'todo:2');
  await queue.enqueue('todo.upsert', {'id': '3', 'title': ''}); // invalid
  await queue.enqueue('todo.delete', {'id': '2'}, coalesceKey: 'todo:2');
  await Future<void>.delayed(const Duration(milliseconds: 300));
  stdout.writeln('Status: ${queue.status}');

  stdout.writeln('Back online.');
  api.online = true;
  await queue.flush(force: true); // e.g. from a connectivity listener

  stdout.writeln('Server state: ${api.todos}');
  for (final dead in queue.deadLetters()) {
    stdout.writeln('Rejected: ${dead.operation.payload} (${dead.error})');
    await queue.discardDeadLetter(dead.id);
  }

  await sub.cancel();
  await queue.dispose();
  await store.close();
  await dir.delete(recursive: true);
}
