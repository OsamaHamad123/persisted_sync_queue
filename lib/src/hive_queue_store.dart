import 'dart:convert';

import 'package:hive_ce/hive_ce.dart';

import 'queue_store.dart';

/// A [QueueStore] backed by [Hive CE](https://pub.dev/packages/hive_ce)
/// boxes: one `Box<String>` per bucket, each value a JSON string. No type
/// adapters or code generation are needed.
///
/// Initialise Hive first (`Hive.init(path)` in Dart, `Hive.initFlutter()`
/// from `hive_ce_flutter` in Flutter), then open the store:
///
/// ```dart
/// final store = await HiveQueueStore.open();
/// final queue = SyncQueue(store: store, handler: myHandler);
/// ```
class HiveQueueStore implements QueueStore {
  HiveQueueStore._(this._boxes);

  /// The buckets the `SyncQueue` uses.
  static const defaultBuckets = <String>['queue', 'dead', 'meta'];

  /// Opens (or creates) the boxes `<name>_<bucket>` for every bucket.
  ///
  /// Pass [encryptionCipher] (for example a `HiveAesCipher`) to encrypt the
  /// queue at rest, and [hive] to use a Hive instance other than the global
  /// `Hive`.
  static Future<HiveQueueStore> open({
    String name = 'persisted_sync_queue',
    List<String> buckets = defaultBuckets,
    HiveCipher? encryptionCipher,
    HiveInterface? hive,
  }) async {
    final h = hive ?? Hive;
    final boxes = <String, Box<String>>{};
    for (final bucket in buckets) {
      boxes[bucket] = await h.openBox<String>(
        '${name}_$bucket',
        encryptionCipher: encryptionCipher,
      );
    }
    return HiveQueueStore._(boxes);
  }

  final Map<String, Box<String>> _boxes;

  Box<String> _box(String bucket) {
    final box = _boxes[bucket];
    if (box == null) {
      throw StateError(
        'Bucket "$bucket" was not opened. Pass it to HiveQueueStore.open.',
      );
    }
    return box;
  }

  static Map<String, Object?> _decode(String raw) =>
      (jsonDecode(raw) as Map).cast<String, Object?>();

  @override
  Iterable<String> keys(String bucket) =>
      _box(bucket).keys.map((k) => k.toString());

  @override
  Map<String, Object?>? get(String bucket, String key) {
    final raw = _box(bucket).get(key);
    return raw == null ? null : _decode(raw);
  }

  @override
  Map<String, Map<String, Object?>> entries(String bucket) {
    final box = _box(bucket);
    return {
      for (final k in box.keys) k.toString(): _decode(box.get(k)!),
    };
  }

  @override
  Future<void> put(String bucket, String key, Map<String, Object?> value) =>
      _box(bucket).put(key, jsonEncode(value));

  @override
  Future<void> delete(String bucket, String key) => _box(bucket).delete(key);

  @override
  Future<void> clear(String bucket) => _box(bucket).clear();

  /// Flushes pending writes to disk and closes every box.
  Future<void> close() async {
    for (final box in _boxes.values) {
      await box.close();
    }
  }
}
