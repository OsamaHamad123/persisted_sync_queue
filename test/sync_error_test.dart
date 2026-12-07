import 'dart:async';

import 'package:persisted_sync_queue/persisted_sync_queue.dart';
import 'package:test/test.dart';

void main() {
  test('default classifier', () {
    expect(
      defaultSyncErrorClassifier(const SyncException.transient('x')),
      SyncErrorKind.transient,
    );
    expect(
      defaultSyncErrorClassifier(const SyncException.auth('x')),
      SyncErrorKind.auth,
    );
    expect(
      defaultSyncErrorClassifier(const SyncException.permanent('x')),
      SyncErrorKind.permanent,
    );
    expect(
      defaultSyncErrorClassifier(
        const SyncException(SyncErrorKind.unknown, 'x'),
      ),
      SyncErrorKind.unknown,
    );
    expect(
      defaultSyncErrorClassifier(TimeoutException('t')),
      SyncErrorKind.transient,
    );
    expect(defaultSyncErrorClassifier(StateError('?')), SyncErrorKind.unknown);
  });

  test('classifyHttpStatus', () {
    for (final s in [401, 403]) {
      expect(classifyHttpStatus(s), SyncErrorKind.auth, reason: '$s');
    }
    for (final s in [408, 425, 429, 500, 502, 503, 599]) {
      expect(classifyHttpStatus(s), SyncErrorKind.transient, reason: '$s');
    }
    for (final s in [400, 404, 409, 422]) {
      expect(classifyHttpStatus(s), SyncErrorKind.permanent, reason: '$s');
    }
    for (final s in [200, 302, 600]) {
      expect(classifyHttpStatus(s), SyncErrorKind.unknown, reason: '$s');
    }
  });

  test('SyncException.toString names the kind', () {
    expect(
      const SyncException.permanent('bad').toString(),
      'SyncException(permanent): bad',
    );
  });
}
