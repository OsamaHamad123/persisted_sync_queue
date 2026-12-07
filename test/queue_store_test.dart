import 'dart:io';

import 'package:hive_ce/hive_ce.dart';
import 'package:persisted_sync_queue/persisted_sync_queue.dart';
import 'package:test/test.dart';

import 'fake_api.dart';

void main() {
  late Directory dir;

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('persisted_sync_queue_test');
    Hive.init(dir.path);
  });

  tearDown(() async {
    await Hive.close();
    if (dir.existsSync()) dir.deleteSync(recursive: true);
  });

  void contract(String name, Future<QueueStore> Function() create) {
    group(name, () {
      test('put, get, keys, entries, delete, clear', () async {
        final s = await create();
        expect(s.keys('queue'), isEmpty);
        expect(s.get('queue', 'a'), isNull);
        await s.put('queue', 'a', {
          'n': 1,
          'list': [1, 2]
        });
        await s.put('queue', 'b', {'n': 2});
        await s.put('dead', 'a', {'other': true});
        expect(s.keys('queue'), unorderedEquals(['a', 'b']));
        expect(s.get('queue', 'a'), {
          'n': 1,
          'list': [1, 2]
        });
        expect(s.entries('queue'), {
          'a': {
            'n': 1,
            'list': [1, 2]
          },
          'b': {'n': 2},
        });
        await s.put('queue', 'a', {'n': 3});
        expect(s.get('queue', 'a'), {'n': 3});
        await s.delete('queue', 'a');
        await s.delete('queue', 'missing');
        expect(s.keys('queue'), ['b']);
        await s.clear('queue');
        expect(s.keys('queue'), isEmpty);
        expect(s.keys('dead'), ['a'], reason: 'buckets are independent');
      });
    });
  }

  contract('InMemoryQueueStore', () async => InMemoryQueueStore());
  contract('HiveQueueStore', () => HiveQueueStore.open(name: 'contract'));

  test('InMemoryQueueStore copies values', () async {
    final s = InMemoryQueueStore();
    final value = <String, Object?>{'n': 1};
    await s.put('queue', 'a', value);
    value['n'] = 2;
    expect(s.get('queue', 'a'), {'n': 1});
  });

  test('HiveQueueStore throws for a bucket it did not open', () async {
    final s = await HiveQueueStore.open(name: 'few', buckets: ['queue']);
    expect(() => s.keys('dead'), throwsStateError);
  });

  test('the queue survives an app restart', () async {
    var store = await HiveQueueStore.open(name: 'restart');
    final offline = FakeApi()
      ..errors.addAll([
        for (var i = 0; i < 5; i++) const SyncException.transient('offline'),
      ]);
    var queue = SyncQueue(store: store, handler: offline.handle);
    final a = await queue.enqueue('todo.upsert', {'id': 'a'});
    await queue.enqueue('todo.delete', {'id': 'a'});
    await queue.flush();
    expect(queue.pendingCount, 2);
    await queue.dispose();
    await store.close();
    await Hive.close();

    // Process killed; a new one starts.
    Hive.init(dir.path);
    store = await HiveQueueStore.open(name: 'restart');
    final online = FakeApi();
    queue = SyncQueue(store: store, handler: online.handle);
    expect(queue.pendingCount, 2);
    expect(queue.pending.first.attempts, isPositive);
    await queue.flush();
    expect(online.sent, ['todo.upsert:a', 'todo.delete:a']);
    expect(online.ids.first, a.id, reason: 'same idempotency key');
    final next = await queue.enqueue('todo.upsert', {'id': 'b'});
    expect(next.seq, 3);
    await queue.dispose();
  });

  test('HiveQueueStore can encrypt the queue at rest', () async {
    final key = List<int>.generate(32, (i) => i);
    final s = await HiveQueueStore.open(
      name: 'secret',
      encryptionCipher: HiveAesCipher(key),
    );
    await s.put('queue', 'a', {'token': 'very-secret-value'});
    await s.close();
    final bytes = File('${dir.path}/secret_queue.hive').readAsBytesSync();
    expect(String.fromCharCodes(bytes), isNot(contains('very-secret-value')));
    final again = await HiveQueueStore.open(
      name: 'secret',
      encryptionCipher: HiveAesCipher(key),
    );
    expect(again.get('queue', 'a'), {'token': 'very-secret-value'});
  });
}
