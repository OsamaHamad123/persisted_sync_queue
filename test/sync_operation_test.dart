import 'dart:math';

import 'package:persisted_sync_queue/persisted_sync_queue.dart';
import 'package:test/test.dart';

void main() {
  final created = DateTime.utc(2026, 12, 7, 10);

  test('round-trips through JSON', () {
    final op = SyncOperation(
      id: 'id-1',
      type: 'todo.upsert',
      payload: const {
        'id': 't1',
        'tags': ['a'],
      },
      seq: 7,
      createdAt: created,
      coalesceKey: 'todo:t1',
      owner: 'u1',
      attempts: 2,
      lastError: 'boom',
    );
    final back = SyncOperation.fromJson(op.toJson());
    expect(back.id, op.id);
    expect(back.type, op.type);
    expect(back.payload, op.payload);
    expect(back.seq, 7);
    expect(back.createdAt, created);
    expect(back.coalesceKey, 'todo:t1');
    expect(back.owner, 'u1');
    expect(back.attempts, 2);
    expect(back.lastError, 'boom');
    expect(back, op);
    expect(back.hashCode, op.hashCode);
  });

  test('omits empty optional fields', () {
    final json = SyncOperation(
      id: 'i',
      type: 't',
      payload: const {},
      seq: 1,
      createdAt: created,
    ).toJson();
    expect(
      json.keys,
      unorderedEquals(['id', 'type', 'payload', 'seq', 'createdAt']),
    );
  });

  test('fromJson tolerates missing optional fields', () {
    final op = SyncOperation.fromJson({'id': 'i', 'type': 't', 'seq': 1});
    expect(op.payload, isEmpty);
    expect(op.createdAt, DateTime.fromMillisecondsSinceEpoch(0, isUtc: true));
    expect(op.attempts, 0);
  });

  test('fromJson rejects a non-operation', () {
    expect(
      () => SyncOperation.fromJson({'type': 't'}),
      throwsFormatException,
    );
  });

  test('copyWith replaces only the given fields', () {
    final op = SyncOperation(
      id: 'i',
      type: 't',
      payload: const {'a': 1},
      seq: 1,
      createdAt: created,
      lastError: 'old',
    );
    final c = op.copyWith(attempts: 3);
    expect(c.attempts, 3);
    expect(c.lastError, 'old');
    expect(c.seq, 1);
    expect(op.copyWith(seq: 9, lastError: 'new').lastError, 'new');
    expect(op.copyWith(seq: 9), isNot(op));
    expect(op.toString(), contains('t'));
  });

  test('newId returns distinct v4 UUIDs', () {
    final pattern = RegExp(
      r'^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$',
    );
    final ids = {for (var i = 0; i < 100; i++) SyncOperation.newId()};
    expect(ids, hasLength(100));
    expect(ids.every(pattern.hasMatch), isTrue);
    expect(SyncOperation.newId(Random(1)), SyncOperation.newId(Random(1)));
  });
}
