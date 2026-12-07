import 'dart:async';

/// What the queue should do with an operation whose send failed.
enum SyncErrorKind {
  /// Temporary (offline, timeout, server overloaded, rate limited): keep the
  /// operation, back off, try again. Transient failures never drop an
  /// operation.
  transient,

  /// The session or token expired. The queue calls `onAuthError` (refresh
  /// your session there) and retries the operation once right away. If that
  /// fails with an auth error again, it is treated as [transient].
  auth,

  /// The server will reject this operation forever (validation error,
  /// constraint violation, permission denied). The operation is moved to the
  /// dead-letter store so the queue can move on, and you can still show,
  /// retry or discard it.
  permanent,

  /// Not recognised. Retried with backoff, but only up to
  /// `RetryPolicy.maxUnknownAttempts`, so an unrecognised permanent error
  /// cannot block every later write forever.
  unknown,
}

/// Decides how the queue reacts to an error thrown by your handler.
typedef SyncErrorClassifier = SyncErrorKind Function(Object error);

/// An exception your handler can throw to tell the queue exactly how to
/// treat a failure, without writing a custom [SyncErrorClassifier].
class SyncException implements Exception {
  /// Creates an exception of the given [kind].
  const SyncException(this.kind, this.message);

  /// A temporary failure: retry later with backoff.
  const SyncException.transient(this.message) : kind = SyncErrorKind.transient;

  /// The session expired: refresh it and retry.
  const SyncException.auth(this.message) : kind = SyncErrorKind.auth;

  /// The server will never accept this operation: dead-letter it.
  const SyncException.permanent(this.message) : kind = SyncErrorKind.permanent;

  /// How the queue should treat this failure.
  final SyncErrorKind kind;

  /// A human-readable description.
  final String message;

  @override
  String toString() => 'SyncException(${kind.name}): $message';
}

/// The classifier used when you do not pass one.
///
/// * [SyncException] maps to its own [SyncException.kind].
/// * [TimeoutException] is [SyncErrorKind.transient].
/// * Anything else is [SyncErrorKind.unknown] (retried up to a cap).
///
/// Most apps wrap it to recognise their HTTP client's errors, for example:
///
/// ```dart
/// SyncErrorKind classify(Object e) => switch (e) {
///       HttpException(statusCode: >= 500 || 429) => SyncErrorKind.transient,
///       HttpException(statusCode: 401) => SyncErrorKind.auth,
///       HttpException(statusCode: >= 400) => SyncErrorKind.permanent,
///       _ => defaultSyncErrorClassifier(e),
///     };
/// ```
SyncErrorKind defaultSyncErrorClassifier(Object error) => switch (error) {
      SyncException(:final kind) => kind,
      TimeoutException() => SyncErrorKind.transient,
      _ => SyncErrorKind.unknown,
    };

/// Classifies an HTTP status code the way most REST backends need it.
///
/// * 401, 403: [SyncErrorKind.auth]
/// * 408, 425, 429 and 5xx: [SyncErrorKind.transient]
/// * other 4xx: [SyncErrorKind.permanent]
/// * anything else: [SyncErrorKind.unknown]
SyncErrorKind classifyHttpStatus(int status) {
  if (status == 401 || status == 403) return SyncErrorKind.auth;
  if (status == 408 || status == 425 || status == 429) {
    return SyncErrorKind.transient;
  }
  if (status >= 500 && status < 600) return SyncErrorKind.transient;
  if (status >= 400 && status < 500) return SyncErrorKind.permanent;
  return SyncErrorKind.unknown;
}
