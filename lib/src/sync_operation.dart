import 'dart:math';

/// One pending write, as stored in the queue and handed to your
/// `SyncHandler`.
///
/// Operations are immutable values. The queue creates them in
/// `SyncQueue.enqueue` and persists them as JSON-compatible maps, so the
/// [payload] must only contain JSON-encodable values (`null`, `bool`, `num`,
/// `String`, `List` and `Map<String, ...>` of those).
class SyncOperation {
  /// Creates an operation. Normally you do not call this yourself: use
  /// `SyncQueue.enqueue`, which assigns [id], [seq] and [createdAt].
  const SyncOperation({
    required this.id,
    required this.type,
    required this.payload,
    required this.seq,
    required this.createdAt,
    this.coalesceKey,
    this.owner,
    this.attempts = 0,
    this.lastError,
  });

  /// Restores an operation from [toJson] output.
  ///
  /// Throws a [FormatException] if [json] is missing a required field.
  factory SyncOperation.fromJson(Map<String, Object?> json) {
    final id = json['id'];
    final type = json['type'];
    final seq = json['seq'];
    if (id is! String || type is! String || seq is! int) {
      throw FormatException('Not a SyncOperation', json);
    }
    final payload = json['payload'];
    return SyncOperation(
      id: id,
      type: type,
      payload: payload is Map
          ? Map<String, Object?>.from(payload)
          : const <String, Object?>{},
      seq: seq,
      createdAt: DateTime.tryParse(json['createdAt'] as String? ?? '') ??
          DateTime.fromMillisecondsSinceEpoch(0, isUtc: true),
      coalesceKey: json['coalesceKey'] as String?,
      owner: json['owner'] as String?,
      attempts: json['attempts'] as int? ?? 0,
      lastError: json['lastError'] as String?,
    );
  }

  /// Unique, stable identifier of this operation, also used as the
  /// **idempotency key**: it stays the same across retries and app restarts,
  /// so a server that remembers it can safely ignore a replayed request whose
  /// first attempt succeeded but whose response was lost.
  final String id;

  /// What kind of write this is, for example `todo.upsert` or `todo.delete`.
  /// The queue never interprets it; your handler dispatches on it.
  final String type;

  /// The data your handler needs to perform the write.
  final Map<String, Object?> payload;

  /// Position in the queue. A persisted monotonic counter (not the wall
  /// clock), so changing the device time can never reorder operations.
  final int seq;

  /// When the operation was enqueued (UTC).
  final DateTime createdAt;

  /// Operations sharing a coalesce key replace each other while pending:
  /// only the newest is sent. Use it for "set the full state of X" writes.
  final String? coalesceKey;

  /// The account that enqueued the operation, if the queue has an
  /// `ownerResolver`. Operations of another account are held, not sent.
  final String? owner;

  /// How many times sending this operation has failed so far.
  final int attempts;

  /// The last error message, if a previous attempt failed.
  final String? lastError;

  /// Returns a copy with the given fields replaced.
  SyncOperation copyWith({
    int? seq,
    int? attempts,
    String? lastError,
  }) =>
      SyncOperation(
        id: id,
        type: type,
        payload: payload,
        seq: seq ?? this.seq,
        createdAt: createdAt,
        coalesceKey: coalesceKey,
        owner: owner,
        attempts: attempts ?? this.attempts,
        lastError: lastError ?? this.lastError,
      );

  /// A JSON-compatible representation, used for persistence.
  Map<String, Object?> toJson() => {
        'id': id,
        'type': type,
        'payload': payload,
        'seq': seq,
        'createdAt': createdAt.toUtc().toIso8601String(),
        if (coalesceKey != null) 'coalesceKey': coalesceKey,
        if (owner != null) 'owner': owner,
        if (attempts != 0) 'attempts': attempts,
        if (lastError != null) 'lastError': lastError,
      };

  @override
  bool operator ==(Object other) =>
      other is SyncOperation && other.id == id && other.seq == seq;

  @override
  int get hashCode => Object.hash(id, seq);

  @override
  String toString() => 'SyncOperation($type, id: $id, seq: $seq)';

  static final Random _random = Random.secure();

  /// Generates a random RFC 4122 version 4 UUID, used as the default [id].
  static String newId([Random? random]) {
    final r = random ?? _random;
    final bytes = List<int>.generate(16, (_) => r.nextInt(256));
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    final hex = bytes.map((b) => b.toRadixString(16).padLeft(2, '0')).join();
    return '${hex.substring(0, 8)}-${hex.substring(8, 12)}-'
        '${hex.substring(12, 16)}-${hex.substring(16, 20)}-${hex.substring(20)}';
  }
}
