import 'dart:math';

/// How long the queue waits after a failed send, and when it gives up on
/// unrecognised errors.
///
/// The delay grows exponentially from [minBackoff], is capped at
/// [maxBackoff], and is spread by +/- [jitter] so many devices coming back
/// online do not retry in lock-step.
class RetryPolicy {
  /// Creates a retry policy.
  const RetryPolicy({
    this.minBackoff = const Duration(seconds: 2),
    this.maxBackoff = const Duration(minutes: 5),
    this.jitter = 0.2,
    this.maxUnknownAttempts = 20,
  })  : assert(jitter >= 0 && jitter < 1, 'jitter must be in [0, 1)'),
        assert(maxUnknownAttempts > 0, 'maxUnknownAttempts must be > 0');

  /// The delay after the first failure.
  final Duration minBackoff;

  /// The longest delay between two attempts.
  final Duration maxBackoff;

  /// Relative random spread of each delay: 0.2 means +/- 20%.
  final double jitter;

  /// After this many failures with an `unknown` error an operation is
  /// dead-lettered. Transient errors are retried forever.
  final int maxUnknownAttempts;

  /// The delay before the next attempt after [failures] consecutive
  /// failures (1 for the first failure).
  Duration delayFor(int failures, Random random) {
    final exponent = min(max(failures - 1, 0), 30);
    final base = minBackoff.inMicroseconds * pow(2, exponent);
    final capped = min(base, maxBackoff.inMicroseconds.toDouble());
    final spread = 1 - jitter + random.nextDouble() * 2 * jitter;
    return Duration(microseconds: (capped * spread).round());
  }
}
