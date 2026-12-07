import 'dart:math';

import 'package:persisted_sync_queue/persisted_sync_queue.dart';
import 'package:test/test.dart';

void main() {
  test('doubles from minBackoff up to maxBackoff without jitter', () {
    const p = RetryPolicy(
      minBackoff: Duration(seconds: 1),
      maxBackoff: Duration(seconds: 30),
      jitter: 0,
    );
    final r = Random(1);
    expect(
      [for (var i = 1; i <= 7; i++) p.delayFor(i, r).inSeconds],
      [1, 2, 4, 8, 16, 30, 30],
    );
    expect(p.delayFor(0, r), const Duration(seconds: 1));
    expect(p.delayFor(1000, r), const Duration(seconds: 30));
  });

  test('jitter stays within bounds', () {
    const p = RetryPolicy(minBackoff: Duration(seconds: 10));
    final r = Random(42);
    for (var i = 0; i < 200; i++) {
      final ms = p.delayFor(1, r).inMilliseconds;
      expect(ms, inInclusiveRange(8000, 12000));
    }
  });

  test('defaults', () {
    const p = RetryPolicy();
    expect(p.minBackoff, const Duration(seconds: 2));
    expect(p.maxBackoff, const Duration(minutes: 5));
    expect(p.jitter, 0.2);
    expect(p.maxUnknownAttempts, 20);
  });
}
