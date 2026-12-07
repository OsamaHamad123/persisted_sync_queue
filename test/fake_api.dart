import 'dart:async';

import 'package:persisted_sync_queue/persisted_sync_queue.dart';

/// A scripted backend for tests.
class FakeApi {
  /// `type:payload.id` of every successful send, in order.
  final sent = <String>[];

  /// Every attempt (successful or not), as `type:payload.id`.
  final attempts = <String>[];

  /// Ids of every attempt.
  final ids = <String>[];

  /// Errors thrown by the next attempts, first one first.
  final errors = <Object>[];

  /// When set, each send waits for it before completing.
  Completer<void>? gate;

  /// Called at the start of each send.
  void Function(SyncOperation op)? onSend;

  Future<void> handle(SyncOperation op) async {
    final label = '${op.type}:${op.payload['id']}';
    attempts.add(label);
    ids.add(op.id);
    onSend?.call(op);
    final g = gate;
    if (g != null) await g.future;
    if (errors.isNotEmpty) throw errors.removeAt(0);
    sent.add(label);
  }
}
