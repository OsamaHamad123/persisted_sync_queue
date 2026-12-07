import 'dart:async';
import 'dart:math';

import 'queue_store.dart';
import 'retry_policy.dart';
import 'sync_error.dart';
import 'sync_operation.dart';

/// Performs one operation against your backend (REST, GraphQL, Supabase,
/// Firebase, ...). Complete normally on success; throw on failure. The
/// thrown error is classified by the queue's `SyncErrorClassifier`.
///
/// Send `op.id` as an idempotency key if your backend supports one: a retry
/// after a lost response then cannot apply the write twice.
typedef SyncHandler = Future<void> Function(SyncOperation op);

/// A snapshot of the queue, for badges, banners and "unsynced changes"
/// warnings in the UI.
class SyncQueueStatus {
  /// Creates a status snapshot.
  const SyncQueueStatus({
    required this.pending,
    required this.deadLetters,
    this.isFlushing = false,
    this.lastError,
    this.retryAt,
  });

  /// Operations still waiting to reach the backend.
  final int pending;

  /// Operations the backend rejected for good (see `SyncQueue.deadLetters`).
  final int deadLetters;

  /// Whether a flush is running right now.
  final bool isFlushing;

  /// The last transient error, while the queue is backing off.
  final String? lastError;

  /// When the queue will try again on its own, while backing off.
  final DateTime? retryAt;

  /// True when nothing is pending and nothing was rejected.
  bool get isClean => pending == 0 && deadLetters == 0;

  @override
  bool operator ==(Object other) =>
      other is SyncQueueStatus &&
      other.pending == pending &&
      other.deadLetters == deadLetters &&
      other.isFlushing == isFlushing &&
      other.lastError == lastError &&
      other.retryAt == retryAt;

  @override
  int get hashCode =>
      Object.hash(pending, deadLetters, isFlushing, lastError, retryAt);

  @override
  String toString() => 'SyncQueueStatus(pending: $pending, '
      'deadLetters: $deadLetters, isFlushing: $isFlushing'
      '${retryAt == null ? '' : ', retryAt: $retryAt, lastError: $lastError'})';
}

/// An operation the backend rejected permanently. It is kept, not dropped,
/// so the user can see that something did not sync and you can offer to
/// retry or discard it.
class DeadLetter {
  /// Creates a dead letter.
  const DeadLetter({
    required this.operation,
    required this.reason,
    required this.error,
    required this.failedAt,
  });

  /// The rejected operation.
  final SyncOperation operation;

  /// Why it was rejected: [SyncErrorKind.permanent], or
  /// [SyncErrorKind.unknown] after too many attempts.
  final SyncErrorKind reason;

  /// The error message of the last attempt.
  final String error;

  /// When it was rejected (UTC).
  final DateTime failedAt;

  /// The operation's id, used by `SyncQueue.retryDeadLetter` and
  /// `SyncQueue.discardDeadLetter`.
  String get id => operation.id;

  @override
  String toString() => 'DeadLetter(${operation.type}, ${reason.name}: $error)';
}

/// A persisted, ordered queue of writes for offline-first apps.
///
/// Update your local cache first (optimistic UI), then [enqueue] the server
/// write. The queue persists it before returning, then replays operations
/// **in order** through your [SyncHandler] whenever [flush] runs: after an
/// enqueue, on [startPeriodic] ticks, and whenever you call it (on app
/// resume, when connectivity comes back).
///
/// Rules:
/// * **Order** is a persisted monotonic counter, never the wall clock. A
///   failing operation blocks the ones after it, so a delete can never
///   overtake the upsert it follows.
/// * **Errors are classified**: transient errors are retried with
///   exponential backoff and jitter and never dropped; auth errors trigger
///   `onAuthError` and one immediate retry; permanent errors (and unknown
///   ones after `RetryPolicy.maxUnknownAttempts`) go to a dead-letter store.
/// * **Idempotency**: every operation has a stable [SyncOperation.id] you can
///   send as an idempotency key. Enqueueing with an `idempotencyKey` that is
///   already pending is a no-op.
/// * **Coalescing**: a new operation with the same `coalesceKey` replaces a
///   pending one, so ten edits of one record offline cost one request.
/// * **No lost wake-ups**: an operation enqueued while a flush is running
///   makes that flush loop again.
/// * **Per account** (optional): with an `ownerResolver`, each operation
///   remembers who enqueued it, and another account's operations are held
///   until that account is back.
class SyncQueue {
  /// Creates a queue on top of [store] that sends operations with [handler].
  ///
  /// * [classifyError] maps a thrown error to a [SyncErrorKind]
  ///   (default: [defaultSyncErrorClassifier]).
  /// * [retryPolicy] controls backoff and the cap for unknown errors.
  /// * [onAuthError] is awaited after an auth error (refresh your token
  ///   there) before the operation is retried once.
  /// * [ownerResolver] returns the signed-in account, or `null` to hold the
  ///   whole queue (no session yet). Leave it out for single-user apps.
  /// * [autoFlush]: flush right after every [enqueue] (default `true`).
  /// * [clock] and [random] make backoff deterministic in tests.
  /// * [log] receives diagnostic messages (retries, dead letters).
  SyncQueue({
    required QueueStore store,
    required SyncHandler handler,
    SyncErrorClassifier classifyError = defaultSyncErrorClassifier,
    this.retryPolicy = const RetryPolicy(),
    Future<void> Function()? onAuthError,
    String? Function()? ownerResolver,
    this.autoFlush = true,
    DateTime Function()? clock,
    Random? random,
    void Function(String message)? log,
  })  : _store = store,
        _handler = handler,
        _classify = classifyError,
        _onAuthError = onAuthError,
        _ownerResolver = ownerResolver,
        _now = clock ?? DateTime.now,
        _random = random ?? Random(),
        _log = log;

  /// Bucket of the [QueueStore] holding pending operations.
  static const queueBucket = 'queue';

  /// Bucket of the [QueueStore] holding dead letters.
  static const deadBucket = 'dead';

  /// Bucket of the [QueueStore] holding the sequence counter.
  static const metaBucket = 'meta';

  static const _seqKey = 'seq';
  static const _maxErrorLength = 500;

  final QueueStore _store;
  final SyncHandler _handler;
  final SyncErrorClassifier _classify;
  final Future<void> Function()? _onAuthError;
  final String? Function()? _ownerResolver;
  final DateTime Function() _now;
  final Random _random;
  final void Function(String message)? _log;

  /// Backoff and give-up rules.
  final RetryPolicy retryPolicy;

  /// Whether [enqueue] starts a flush on its own.
  final bool autoFlush;

  int? _seq;
  Future<void>? _running;
  String? _inFlightKey;
  bool _dirty = false;
  bool _dirtyForced = false;
  bool _disposed = false;
  int _failures = 0;
  DateTime? _retryAt;
  String? _lastError;
  Timer? _periodic;
  Timer? _retryTimer;
  final _status = StreamController<SyncQueueStatus>.broadcast();

  // ------------------------------------------------------------------ status

  /// Number of operations waiting to be sent (all accounts).
  int get pendingCount => _store.keys(queueBucket).length;

  /// Number of operations the backend rejected for good.
  int get deadLetterCount => _store.keys(deadBucket).length;

  /// The current state of the queue.
  SyncQueueStatus get status => SyncQueueStatus(
        pending: pendingCount,
        deadLetters: deadLetterCount,
        isFlushing: _running != null,
        lastError: _retryAt == null ? null : _lastError,
        retryAt: _retryAt,
      );

  /// Emits the [status] after every enqueue, flush pass and dead-letter
  /// change. Broadcast; it does not replay the current value, read [status]
  /// for that.
  Stream<SyncQueueStatus> get statusChanges => _status.stream;

  /// Emits the number of pending operations whenever it changes.
  Stream<int> get pendingCountChanges =>
      statusChanges.map((s) => s.pending).distinct();

  /// Pending operations, in the order they will be sent.
  List<SyncOperation> get pending =>
      [for (final e in _ordered()) e.value].toList(growable: false);

  /// Whether an operation with [coalesceKey] is still waiting to be sent.
  ///
  /// Use it when merging a server pull into your cache: skip records that
  /// have an unsent local edit instead of overwriting them.
  bool hasPending(String coalesceKey) => _store
      .entries(queueBucket)
      .values
      .any((json) => json['coalesceKey'] == coalesceKey);

  // ----------------------------------------------------------------- enqueue

  /// Persists a new operation and, if [autoFlush] is on, starts sending it.
  ///
  /// The returned future completes once the operation is stored (not once
  /// it is sent): after that it survives the app being killed.
  ///
  /// * [type] tells your handler what to do (for example `todo.upsert`).
  /// * [payload] must be JSON-encodable.
  /// * [idempotencyKey] becomes the operation's [SyncOperation.id]; if an
  ///   operation with this id is already pending, nothing is enqueued and
  ///   that operation is returned. Defaults to a random UUID.
  /// * [coalesceKey]: pending operations with the same key (and owner) are
  ///   removed, so only the newest is sent. The operation currently being
  ///   sent is never removed.
  Future<SyncOperation> enqueue(
    String type,
    Map<String, Object?> payload, {
    String? idempotencyKey,
    String? coalesceKey,
  }) async {
    _checkNotDisposed();
    final owner = _ownerResolver?.call();
    if (idempotencyKey != null) {
      for (final e in _store.entries(queueBucket).entries) {
        if (e.value['id'] == idempotencyKey) {
          return SyncOperation.fromJson(e.value);
        }
      }
    }
    if (coalesceKey != null) {
      for (final e in _store.entries(queueBucket).entries) {
        if (e.key == _inFlightKey) continue;
        final json = e.value;
        if (json['coalesceKey'] == coalesceKey && json['owner'] == owner) {
          await _store.delete(queueBucket, e.key);
        }
      }
    }
    final seq = _nextSeq();
    final op = SyncOperation(
      id: idempotencyKey ?? SyncOperation.newId(_random),
      type: type,
      payload: payload,
      seq: seq,
      createdAt: _now().toUtc(),
      coalesceKey: coalesceKey,
      owner: owner,
    );
    await _store.put(queueBucket, _keyFor(seq), op.toJson());
    await _store.put(metaBucket, _seqKey, {'v': seq});
    _emit();
    // A fresh user action is worth an immediate try even while backing off.
    if (autoFlush) unawaited(flush(force: true));
    return op;
  }

  int _nextSeq() {
    _seq ??= [
      _store.get(metaBucket, _seqKey)?['v'] as int? ?? 0,
      for (final json in _store.entries(queueBucket).values)
        json['seq'] as int? ?? 0,
      for (final json in _store.entries(deadBucket).values)
        json['seq'] as int? ?? 0,
    ].reduce(max);
    return _seq = _seq! + 1;
  }

  static String _keyFor(int seq) => 'op_${seq.toString().padLeft(15, '0')}';

  // ------------------------------------------------------------------- flush

  /// Sends pending operations in order until the queue is empty or a send
  /// fails with a retryable error.
  ///
  /// Safe to call at any time: a call made while a flush is running joins
  /// it (and makes it loop once more, so nothing enqueued meanwhile waits
  /// for the next trigger).
  ///
  /// While backing off after a transient error, calls return immediately
  /// unless [force] is `true`. Force it for user actions, app resume and
  /// connectivity regained.
  Future<void> flush({bool force = false}) {
    if (_disposed) return _running ?? Future.value();
    final retryAt = _retryAt;
    final backingOff = !force && retryAt != null && _now().isBefore(retryAt);
    final running = _running;
    if (running != null) {
      if (!backingOff) _dirty = true;
      if (force) _dirtyForced = true;
      return running;
    }
    if (backingOff) return Future.value();
    final f = _drain().whenComplete(() {
      _running = null;
      _emit();
    });
    _running = f;
    _emit();
    return f;
  }

  Future<void> _drain() async {
    bool blocked;
    do {
      _dirty = false;
      final forced = _dirtyForced;
      _dirtyForced = false;
      blocked = await _pass();
      // After a failure only a forced caller (new write, resume) earns an
      // immediate retry; everyone else waits for the backoff.
      if (blocked && !forced && !_dirtyForced) break;
    } while (_dirty && !_disposed);
  }

  /// One pass over the queue. Returns true if it stopped early (retryable
  /// failure or no owner); the rest waits, to keep order.
  Future<bool> _pass() async {
    final resolver = _ownerResolver;
    final owner = resolver?.call();
    if (resolver != null && owner == null) return true;
    for (final entry in _ordered()) {
      if (_disposed) return true;
      // Re-read: coalescing may have replaced it since the snapshot.
      final json = _store.get(queueBucket, entry.key);
      if (json == null) continue;
      final op = SyncOperation.fromJson(json);
      if (op.owner != null && op.owner != owner) continue;
      _inFlightKey = entry.key;
      final _Outcome outcome;
      try {
        outcome = await _send(op);
      } finally {
        _inFlightKey = null;
      }
      switch (outcome) {
        case _Sent():
          await _store.delete(queueBucket, entry.key);
          _failures = 0;
          _retryAt = null;
          _lastError = null;
          _retryTimer?.cancel();
          _emit();
        case _Rejected(:final kind, :final error):
          _log?.call('SyncQueue: dead-letter ${op.type} (${kind.name}): '
              '$error');
          await _store.put(deadBucket, op.id, {
            ...op.toJson(),
            'reason': kind.name,
            'error': _short(error),
            'failedAt': _now().toUtc().toIso8601String(),
          });
          await _store.delete(queueBucket, entry.key);
          _emit();
        case _Retry(:final error):
          await _store.put(
            queueBucket,
            entry.key,
            op
                .copyWith(attempts: op.attempts + 1, lastError: _short(error))
                .toJson(),
          );
          _scheduleRetry(error);
          return true;
      }
    }
    return false;
  }

  Future<_Outcome> _send(SyncOperation op) async {
    try {
      await _handler(op);
      return const _Sent();
    } catch (e) {
      var kind = _classify(e);
      Object error = e;
      if (kind == SyncErrorKind.auth) {
        final refresh = _onAuthError;
        if (refresh == null) {
          kind = SyncErrorKind.transient;
        } else {
          try {
            await refresh();
            await _handler(op);
            return const _Sent();
          } catch (e2) {
            error = e2;
            kind = _classify(e2);
            // Still unauthorised after a refresh: the session is gone. Wait.
            if (kind == SyncErrorKind.auth) kind = SyncErrorKind.transient;
          }
        }
      }
      return switch (kind) {
        SyncErrorKind.permanent => _Rejected(kind, error),
        SyncErrorKind.unknown
            when op.attempts + 1 >= retryPolicy.maxUnknownAttempts =>
          _Rejected(kind, error),
        _ => _Retry(error),
      };
    }
  }

  List<MapEntry<String, SyncOperation>> _ordered() {
    final list = [
      for (final e in _store.entries(queueBucket).entries)
        MapEntry(e.key, SyncOperation.fromJson(e.value)),
    ]..sort((a, b) {
        final bySeq = a.value.seq.compareTo(b.value.seq);
        return bySeq != 0 ? bySeq : a.key.compareTo(b.key);
      });
    return list;
  }

  void _scheduleRetry(Object error) {
    _failures++;
    final delay = retryPolicy.delayFor(_failures, _random);
    _retryAt = _now().add(delay);
    _lastError = _short(error);
    _log?.call('SyncQueue: retry in ${delay.inMilliseconds}ms: $_lastError');
    _retryTimer?.cancel();
    _retryTimer = Timer(delay, () => unawaited(flush()));
  }

  static String _short(Object e) {
    final s = e.toString();
    return s.length > _maxErrorLength ? s.substring(0, _maxErrorLength) : s;
  }

  // ------------------------------------------------------------ dead letters

  /// Operations the backend rejected, oldest first.
  List<DeadLetter> deadLetters() {
    final list = [
      for (final json in _store.entries(deadBucket).values)
        DeadLetter(
          operation: SyncOperation.fromJson(json),
          reason: SyncErrorKind.values.asNameMap()[json['reason']] ??
              SyncErrorKind.unknown,
          error: json['error'] as String? ?? '',
          failedAt: DateTime.tryParse(json['failedAt'] as String? ?? '') ??
              DateTime.fromMillisecondsSinceEpoch(0, isUtc: true),
        ),
    ]..sort((a, b) => a.operation.seq.compareTo(b.operation.seq));
    return list;
  }

  /// Moves a dead letter back to the end of the queue (attempts reset,
  /// same id) and flushes. Does nothing if [id] is unknown.
  Future<void> retryDeadLetter(String id) async {
    _checkNotDisposed();
    final json = _store.get(deadBucket, id);
    if (json == null) return;
    final old = SyncOperation.fromJson(json);
    final seq = _nextSeq();
    final op = SyncOperation(
      id: old.id,
      type: old.type,
      payload: old.payload,
      seq: seq,
      createdAt: old.createdAt,
      coalesceKey: old.coalesceKey,
      owner: old.owner,
    );
    await _store.put(queueBucket, _keyFor(seq), op.toJson());
    await _store.put(metaBucket, _seqKey, {'v': seq});
    await _store.delete(deadBucket, id);
    _emit();
    if (autoFlush) unawaited(flush(force: true));
  }

  /// Deletes a dead letter for good.
  Future<void> discardDeadLetter(String id) async {
    await _store.delete(deadBucket, id);
    _emit();
  }

  /// Removes every pending operation and dead letter, for example on sign
  /// out. The operation being sent right now, if any, may still complete.
  Future<void> clear() async {
    await _store.clear(queueBucket);
    await _store.clear(deadBucket);
    _failures = 0;
    _retryAt = null;
    _lastError = null;
    _retryTimer?.cancel();
    _emit();
  }

  // --------------------------------------------------------------- lifecycle

  /// Calls [flush] every [interval] until [stopPeriodic] or [dispose].
  void startPeriodic({Duration interval = const Duration(minutes: 1)}) {
    _checkNotDisposed();
    _periodic?.cancel();
    _periodic = Timer.periodic(interval, (_) => unawaited(flush()));
  }

  /// Stops the timer started by [startPeriodic].
  void stopPeriodic() {
    _periodic?.cancel();
    _periodic = null;
  }

  /// Stops timers, lets the operation being sent finish, and closes
  /// [statusChanges]. Pending operations stay in the store for the next
  /// queue created on it. The queue cannot be used afterwards.
  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    _periodic?.cancel();
    _retryTimer?.cancel();
    await _running;
    await _status.close();
  }

  void _checkNotDisposed() {
    if (_disposed) throw StateError('SyncQueue was disposed.');
  }

  void _emit() {
    if (!_status.isClosed) _status.add(status);
  }
}

sealed class _Outcome {
  const _Outcome();
}

final class _Sent extends _Outcome {
  const _Sent();
}

final class _Rejected extends _Outcome {
  const _Rejected(this.kind, this.error);
  final SyncErrorKind kind;
  final Object error;
}

final class _Retry extends _Outcome {
  const _Retry(this.error);
  final Object error;
}
