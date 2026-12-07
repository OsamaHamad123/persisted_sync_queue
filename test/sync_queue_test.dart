import 'dart:async';
import 'dart:math';

import 'package:fake_async/fake_async.dart';
import 'package:persisted_sync_queue/persisted_sync_queue.dart';
import 'package:test/test.dart';

import 'fake_api.dart';

void main() {
  late InMemoryQueueStore store;
  late FakeApi api;
  late DateTime now;

  setUp(() {
    store = InMemoryQueueStore();
    api = FakeApi();
    now = DateTime.utc(2026, 12, 10, 12);
  });

  SyncQueue queue({
    SyncErrorClassifier classifyError = defaultSyncErrorClassifier,
    RetryPolicy retryPolicy = const RetryPolicy(maxUnknownAttempts: 3),
    Future<void> Function()? onAuthError,
    String? Function()? ownerResolver,
    bool autoFlush = true,
    List<String>? log,
  }) {
    final q = SyncQueue(
      store: store,
      handler: api.handle,
      classifyError: classifyError,
      retryPolicy: retryPolicy,
      onAuthError: onAuthError,
      ownerResolver: ownerResolver,
      autoFlush: autoFlush,
      clock: () => now,
      random: Random(1),
      log: log?.add,
    );
    addTearDown(q.dispose);
    return q;
  }

  /// Lets the flush started by enqueue (and any follow-up pass) finish.
  Future<void> settle(SyncQueue q) async {
    await q.flush();
    await q.flush(force: true);
  }

  group('ordering', () {
    test('sends operations in enqueue order and empties the queue', () async {
      final q = queue();
      await q.enqueue('upsert', {'id': 'a'});
      await q.enqueue('delete', {'id': 'a'});
      await q.enqueue('upsert', {'id': 'b'});
      await settle(q);
      expect(api.sent, ['upsert:a', 'delete:a', 'upsert:b']);
      expect(q.pendingCount, 0);
      expect(q.status.isClean, isTrue);
    });

    test('order is a persisted counter, not the wall clock', () async {
      var q = queue(autoFlush: false);
      now = DateTime.utc(2030);
      await q.enqueue('upsert', {'id': 'a'});
      now = DateTime.utc(2020);
      await q.enqueue('delete', {'id': 'a'});
      await q.dispose();

      // "Restart": a new queue on the same store continues the counter.
      q = queue(autoFlush: false);
      await q.enqueue('upsert', {'id': 'b'});
      expect(q.pending.map((o) => o.seq), [1, 2, 3]);
      await q.flush();
      expect(api.sent, ['upsert:a', 'delete:a', 'upsert:b']);
    });

    test('counter also continues after the meta entry is lost', () async {
      final q = queue(autoFlush: false);
      await q.enqueue('a', {'id': '1'});
      await q.enqueue('a', {'id': '2'});
      await store.clear(SyncQueue.metaBucket);
      final q2 = queue(autoFlush: false);
      final op = await q2.enqueue('a', {'id': '3'});
      expect(op.seq, 3);
    });

    test('a failing operation blocks the ones after it', () async {
      final q = queue();
      api.errors.add(TimeoutException('offline'));
      await q.enqueue('upsert', {'id': 'a'});
      await q.flush();
      expect(api.attempts, ['upsert:a']);
      expect(api.sent, isEmpty);
      expect(q.pendingCount, 1);
    });

    test('pending lists operations in send order', () async {
      final q = queue(autoFlush: false);
      await q.enqueue('x', {'id': '1'});
      await q.enqueue('y', {'id': '2'});
      expect(q.pending.map((o) => o.type), ['x', 'y']);
    });
  });

  group('retry and backoff', () {
    test('transient errors back off exponentially and never drop', () {
      fakeAsync((async) {
        final q = SyncQueue(
          store: store,
          handler: api.handle,
          clock: () => now.add(async.elapsed),
          random: Random(1),
          retryPolicy: const RetryPolicy(
            minBackoff: Duration(seconds: 2),
            maxBackoff: Duration(seconds: 10),
            jitter: 0,
          ),
        );
        api.errors.addAll([
          for (var i = 0; i < 4; i++) const SyncException.transient('503'),
        ]);
        unawaited(q.enqueue('upsert', {'id': 'a'}));
        async.flushMicrotasks();
        expect(api.attempts, hasLength(1));
        expect(q.status.retryAt, now.add(const Duration(seconds: 2)));
        expect(q.status.lastError, contains('503'));

        async.elapse(const Duration(seconds: 2));
        expect(api.attempts, hasLength(2));
        async.elapse(const Duration(seconds: 4));
        expect(api.attempts, hasLength(3));
        async.elapse(const Duration(seconds: 8));
        expect(api.attempts, hasLength(4));
        async.elapse(const Duration(seconds: 9));
        expect(api.attempts, hasLength(4), reason: 'capped at 10s');
        async.elapse(const Duration(seconds: 1));
        expect(api.attempts, hasLength(5));
        expect(api.sent, ['upsert:a']);
        expect(q.pendingCount, 0);
        expect(q.status.retryAt, isNull);
        expect(q.status.lastError, isNull);
        unawaited(q.dispose());
        async.flushMicrotasks();
      });
    });

    test('a plain flush waits for the backoff, a forced one does not',
        () async {
      final q = queue();
      api.errors.add(const SyncException.transient('down'));
      await q.enqueue('upsert', {'id': 'a'});
      await q.flush();
      expect(api.attempts, hasLength(1));
      await q.flush();
      expect(api.attempts, hasLength(1));
      await q.flush(force: true);
      expect(api.attempts, hasLength(2));
      expect(api.sent, ['upsert:a']);
    });

    test('attempts and last error are persisted with the operation', () async {
      final q = queue();
      api.errors.add(const SyncException.transient('boom'));
      await q.enqueue('upsert', {'id': 'a'});
      await q.flush();
      final op = q.pending.single;
      expect(op.attempts, 1);
      expect(op.lastError, contains('boom'));
    });

    test('the same id is sent on every retry (idempotency key)', () async {
      final q = queue();
      api.errors.add(const SyncException.transient('x'));
      final op = await q.enqueue('upsert', {'id': 'a'});
      await settle(q);
      expect(api.ids, [op.id, op.id]);
    });

    test('long error messages are truncated', () async {
      final q = queue();
      api.errors.add(SyncException.transient('x' * 2000));
      await q.enqueue('upsert', {'id': 'a'});
      await q.flush();
      expect(q.pending.single.lastError!.length, 500);
    });

    test('logs retries', () async {
      final log = <String>[];
      final q = queue(log: log);
      api.errors.add(const SyncException.transient('x'));
      await q.enqueue('upsert', {'id': 'a'});
      await q.flush();
      expect(log.single, startsWith('SyncQueue: retry in'));
    });
  });

  group('dead letters', () {
    test('permanent errors are dead-lettered and the queue moves on', () async {
      final log = <String>[];
      final q = queue(log: log);
      api.errors.add(const SyncException.permanent('400 bad value'));
      final bad = await q.enqueue('upsert', {'id': 'a'});
      await q.enqueue('upsert', {'id': 'b'});
      await settle(q);
      expect(api.sent, ['upsert:b']);
      expect(q.pendingCount, 0);
      expect(q.deadLetterCount, 1);
      final dead = q.deadLetters().single;
      expect(dead.id, bad.id);
      expect(dead.operation.payload, {'id': 'a'});
      expect(dead.reason, SyncErrorKind.permanent);
      expect(dead.error, contains('400 bad value'));
      expect(dead.failedAt, now);
      expect(dead.toString(), contains('permanent'));
      expect(log.single, contains('dead-letter'));
      expect(q.status.isClean, isFalse);
    });

    test('unknown errors are dead-lettered after maxUnknownAttempts', () async {
      final q = queue();
      api.errors.addAll([StateError('?'), StateError('?'), StateError('?')]);
      await q.enqueue('upsert', {'id': 'a'});
      for (var i = 0; i < 3; i++) {
        await q.flush(force: true);
      }
      expect(api.attempts, hasLength(3));
      expect(q.pendingCount, 0);
      expect(q.deadLetters().single.reason, SyncErrorKind.unknown);
    });

    test('retryDeadLetter re-queues it at the end with the same id', () async {
      final q = queue();
      api.errors.add(const SyncException.permanent('no'));
      final op = await q.enqueue('upsert', {'id': 'a'});
      await settle(q);
      await q.retryDeadLetter(op.id);
      await settle(q);
      expect(api.sent, ['upsert:a']);
      expect(api.ids, [op.id, op.id]);
      expect(q.deadLetterCount, 0);
    });

    test('retryDeadLetter keeps the operation queued when autoFlush is off',
        () async {
      final q = queue(autoFlush: false);
      api.errors.add(const SyncException.permanent('no'));
      final op = await q.enqueue('upsert', {'id': 'a'});
      await q.flush();
      await q.retryDeadLetter(op.id);
      expect(q.pending.single.attempts, 0);
      expect(q.pending.single.seq, greaterThan(op.seq));
      await q.retryDeadLetter('unknown-id'); // no-op
      expect(q.pendingCount, 1);
    });

    test('discardDeadLetter removes it', () async {
      final q = queue();
      api.errors.add(const SyncException.permanent('no'));
      final op = await q.enqueue('upsert', {'id': 'a'});
      await settle(q);
      await q.discardDeadLetter(op.id);
      expect(q.deadLetters(), isEmpty);
    });

    test('dead letters are listed oldest first', () async {
      final q = queue();
      api.errors.addAll([
        const SyncException.permanent('1'),
        const SyncException.permanent('2'),
      ]);
      await q.enqueue('upsert', {'id': 'a'});
      await q.enqueue('upsert', {'id': 'b'});
      await settle(q);
      expect(
        q.deadLetters().map((d) => d.operation.payload['id']),
        ['a', 'b'],
      );
    });
  });

  group('auth', () {
    test('refreshes once and retries right away', () async {
      var refreshes = 0;
      final q = queue(onAuthError: () async => refreshes++);
      api.errors.add(const SyncException.auth('401'));
      await q.enqueue('upsert', {'id': 'a'});
      await q.flush();
      expect(refreshes, 1);
      expect(api.sent, ['upsert:a']);
    });

    test('still unauthorised after a refresh: backs off, keeps it', () async {
      var refreshes = 0;
      final q = queue(onAuthError: () async => refreshes++);
      api.errors.addAll([
        const SyncException.auth('401'),
        const SyncException.auth('401'),
      ]);
      await q.enqueue('upsert', {'id': 'a'});
      await q.flush();
      expect(refreshes, 1);
      expect(q.pendingCount, 1);
      expect(q.status.retryAt, isNotNull);
    });

    test('a failing refresh is classified like any error', () async {
      final q = queue(
        onAuthError: () async => throw const SyncException.permanent('revoked'),
      );
      api.errors.add(const SyncException.auth('401'));
      await q.enqueue('upsert', {'id': 'a'});
      await q.flush();
      expect(q.deadLetters().single.error, contains('revoked'));
    });

    test('without onAuthError an auth error is transient', () async {
      final q = queue();
      api.errors.add(const SyncException.auth('401'));
      await q.enqueue('upsert', {'id': 'a'});
      await q.flush();
      expect(q.pendingCount, 1);
      expect(q.deadLetterCount, 0);
      expect(q.status.retryAt, isNotNull);
    });
  });

  group('idempotency and coalescing', () {
    test('enqueueing a pending idempotency key is a no-op', () async {
      final q = queue(autoFlush: false);
      final first = await q.enqueue('pay', {'id': '1'}, idempotencyKey: 'k1');
      final again = await q.enqueue('pay', {'id': '2'}, idempotencyKey: 'k1');
      expect(again.id, 'k1');
      expect(again.payload, first.payload);
      expect(q.pendingCount, 1);
      await q.flush();
      expect(api.ids, ['k1']);
    });

    test('a coalesce key replaces the pending operation', () async {
      final q = queue(autoFlush: false);
      await q.enqueue('upsert', {'id': 'a', 'v': 1}, coalesceKey: 'todo:a');
      await q.enqueue('upsert', {'id': 'b'}, coalesceKey: 'todo:b');
      await q.enqueue('upsert', {'id': 'a', 'v': 2}, coalesceKey: 'todo:a');
      expect(q.pendingCount, 2);
      expect(q.hasPending('todo:a'), isTrue);
      expect(q.hasPending('todo:c'), isFalse);
      await q.flush();
      expect(api.sent, ['upsert:b', 'upsert:a']);
    });

    test('never removes the operation being sent', () async {
      final q = queue();
      final gate = api.gate = Completer<void>();
      await q.enqueue('upsert', {'id': 'a', 'v': 1}, coalesceKey: 'k');
      await Future<void>.delayed(Duration.zero);
      expect(api.attempts, ['upsert:a']);
      await q.enqueue('upsert', {'id': 'a', 'v': 2}, coalesceKey: 'k');
      expect(q.pendingCount, 2);
      api.gate = null;
      gate.complete();
      await settle(q);
      expect(api.sent, ['upsert:a', 'upsert:a']);
      expect(q.pendingCount, 0);
    });

    test('an operation coalesced away mid-pass is not sent', () async {
      final q = queue(autoFlush: false);
      await q.enqueue('upsert', {'id': 'first'});
      await q.enqueue('upsert', {'id': 'old'}, coalesceKey: 'k');
      final gate = api.gate = Completer<void>();
      final flushing = q.flush();
      await Future<void>.delayed(Duration.zero);
      expect(api.attempts, ['upsert:first']);
      await q.enqueue('upsert', {'id': 'new'}, coalesceKey: 'k');
      api.gate = null;
      gate.complete();
      await flushing;
      await q.flush();
      expect(api.sent, ['upsert:first', 'upsert:new']);
    });

    test('operations of different owners are not coalesced', () async {
      var owner = 'u1';
      final q = queue(autoFlush: false, ownerResolver: () => owner);
      await q.enqueue('upsert', {'id': 'a'}, coalesceKey: 'k');
      owner = 'u2';
      await q.enqueue('upsert', {'id': 'a'}, coalesceKey: 'k');
      expect(q.pendingCount, 2);
    });
  });

  group('flush scheduling', () {
    test('an enqueue during a flush is sent by that flush', () async {
      final q = queue(autoFlush: false);
      await q.enqueue('upsert', {'id': 'a'});
      final gate = api.gate = Completer<void>();
      final flushing = q.flush();
      await Future<void>.delayed(Duration.zero);
      expect(q.status.isFlushing, isTrue);
      await q.enqueue('upsert', {'id': 'b'});
      final joined = q.flush();
      api.gate = null;
      gate.complete();
      await flushing;
      await joined;
      expect(api.sent, ['upsert:a', 'upsert:b']);
      expect(q.status.isFlushing, isFalse);
    });

    test('a forced flush joining a failing pass retries at once', () async {
      final q = queue(autoFlush: false);
      await q.enqueue('upsert', {'id': 'a'});
      final gate = api.gate = Completer<void>();
      api.errors.add(const SyncException.transient('x'));
      final flushing = q.flush();
      await Future<void>.delayed(Duration.zero);
      unawaited(q.flush(force: true));
      api.gate = null;
      gate.complete();
      await flushing;
      expect(api.sent, ['upsert:a']);
    });

    test('autoFlush off: nothing is sent until flush', () async {
      final q = queue(autoFlush: false);
      await q.enqueue('upsert', {'id': 'a'});
      await Future<void>.delayed(Duration.zero);
      expect(api.attempts, isEmpty);
      await q.flush();
      expect(api.sent, ['upsert:a']);
    });

    test('startPeriodic flushes on every tick until stopped', () {
      fakeAsync((async) {
        final q = SyncQueue(
          store: store,
          handler: api.handle,
          autoFlush: false,
        );
        unawaited(q.enqueue('upsert', {'id': 'a'}));
        q.startPeriodic(interval: const Duration(seconds: 30));
        async.elapse(const Duration(seconds: 29));
        expect(api.sent, isEmpty);
        async.elapse(const Duration(seconds: 1));
        expect(api.sent, ['upsert:a']);
        q.stopPeriodic();
        unawaited(q.enqueue('upsert', {'id': 'b'}));
        async.elapse(const Duration(minutes: 5));
        expect(api.sent, ['upsert:a']);
        q.startPeriodic(interval: const Duration(seconds: 30));
        q.startPeriodic(interval: const Duration(seconds: 30)); // restarts
        async.elapse(const Duration(seconds: 30));
        expect(api.sent, ['upsert:a', 'upsert:b']);
        unawaited(q.dispose());
        async.elapse(const Duration(minutes: 5));
      });
    });
  });

  group('owners', () {
    test('no owner: the whole queue is held', () async {
      String? owner;
      final q = queue(ownerResolver: () => owner);
      await q.enqueue('upsert', {'id': 'a'});
      await q.flush();
      expect(api.attempts, isEmpty);
      expect(q.pending.single.owner, isNull);
      owner = 'u1';
      await q.flush(force: true);
      expect(api.sent, ['upsert:a']);
    });

    test("another account's operations are held, not sent or dropped",
        () async {
      var owner = 'u1';
      final q = queue(autoFlush: false, ownerResolver: () => owner);
      await q.enqueue('upsert', {'id': 'mine'});
      owner = 'u2';
      await q.enqueue('upsert', {'id': 'theirs'});
      await q.flush();
      expect(api.sent, ['upsert:theirs']);
      expect(q.pending.single.owner, 'u1');
      owner = 'u1';
      await q.flush();
      expect(api.sent, ['upsert:theirs', 'upsert:mine']);
      expect(q.pendingCount, 0);
    });
  });

  group('status', () {
    test('statusChanges and pendingCountChanges report progress', () async {
      final q = queue(autoFlush: false);
      final counts = <int>[];
      final statuses = <SyncQueueStatus>[];
      q.pendingCountChanges.listen(counts.add);
      q.statusChanges.listen(statuses.add);
      await q.enqueue('upsert', {'id': 'a'});
      await q.enqueue('upsert', {'id': 'b'});
      await q.flush();
      await Future<void>.delayed(Duration.zero);
      expect(counts, [1, 2, 1, 0]);
      expect(statuses.any((s) => s.isFlushing), isTrue);
      expect(statuses.last, const SyncQueueStatus(pending: 0, deadLetters: 0));
    });

    test('status value semantics', () {
      final a = SyncQueueStatus(
        pending: 1,
        deadLetters: 0,
        lastError: 'e',
        retryAt: DateTime.utc(2026),
      );
      final b = SyncQueueStatus(
        pending: 1,
        deadLetters: 0,
        lastError: 'e',
        retryAt: DateTime.utc(2026),
      );
      expect(a, b);
      expect(a.hashCode, b.hashCode);
      expect(a.isClean, isFalse);
      expect(a.toString(), contains('retryAt'));
      expect(
        const SyncQueueStatus(pending: 0, deadLetters: 0).toString(),
        isNot(contains('retryAt')),
      );
    });
  });

  group('lifecycle', () {
    test('clear removes pending operations, dead letters and backoff',
        () async {
      final q = queue(autoFlush: false);
      api.errors.addAll([
        const SyncException.permanent('no'),
        const SyncException.transient('later'),
      ]);
      await q.enqueue('upsert', {'id': 'a'});
      await q.enqueue('upsert', {'id': 'b'});
      await q.flush();
      expect(q.deadLetterCount, 1);
      expect(q.pendingCount, 1);
      await q.clear();
      expect(q.status, const SyncQueueStatus(pending: 0, deadLetters: 0));
    });

    test('dispose lets the in-flight send finish and closes the stream',
        () async {
      final q = SyncQueue(store: store, handler: api.handle);
      var done = false;
      q.statusChanges.listen(null, onDone: () => done = true);
      final gate = api.gate = Completer<void>();
      await q.enqueue('upsert', {'id': 'a'});
      await q.enqueue('upsert', {'id': 'b'});
      await Future<void>.delayed(Duration.zero);
      final disposing = q.dispose();
      gate.complete();
      await disposing;
      await q.dispose(); // idempotent
      expect(api.sent, ['upsert:a'], reason: 'stops between operations');
      expect(store.keys(SyncQueue.queueBucket), hasLength(1));
      expect(done, isTrue);
      expect(() => q.enqueue('x', {}), throwsStateError);
      expect(() => q.retryDeadLetter('x'), throwsStateError);
      expect(q.startPeriodic, throwsStateError);
      await q.flush(); // no-op
      expect(api.attempts, hasLength(1));
    });
  });

  test('a custom classifier decides the outcome', () async {
    final q = queue(
      classifyError: (e) => e is ArgumentError
          ? SyncErrorKind.permanent
          : defaultSyncErrorClassifier(e),
    );
    api.errors.add(ArgumentError('bad'));
    await q.enqueue('upsert', {'id': 'a'});
    await q.flush();
    expect(q.deadLetters().single.reason, SyncErrorKind.permanent);
  });
}
