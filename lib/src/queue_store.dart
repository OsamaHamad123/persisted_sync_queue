/// Persistence used by `SyncQueue`: a few named buckets of JSON-compatible
/// maps, keyed by string.
///
/// Reads are synchronous (the data is expected to be loaded in memory, as
/// Hive boxes are), writes are asynchronous and must be durable once the
/// returned future completes: that is what lets the queue survive the app
/// being killed.
///
/// Implement it to store the queue somewhere else (SQLite, shared
/// preferences, a file). `HiveQueueStore` is the default;
/// [InMemoryQueueStore] is handy in tests.
abstract interface class QueueStore {
  /// The keys stored in [bucket].
  Iterable<String> keys(String bucket);

  /// The value stored under [key] in [bucket], or `null`.
  Map<String, Object?>? get(String bucket, String key);

  /// Every key and value of [bucket].
  Map<String, Map<String, Object?>> entries(String bucket);

  /// Stores [value] under [key] in [bucket], replacing any previous value.
  Future<void> put(String bucket, String key, Map<String, Object?> value);

  /// Removes [key] from [bucket]. Does nothing if it is absent.
  Future<void> delete(String bucket, String key);

  /// Removes every entry of [bucket].
  Future<void> clear(String bucket);
}

/// A [QueueStore] that keeps everything in memory. Nothing survives a
/// restart: use it in tests, or for a queue that only needs to bridge short
/// network outages.
class InMemoryQueueStore implements QueueStore {
  /// Creates an empty store.
  InMemoryQueueStore();

  final Map<String, Map<String, Map<String, Object?>>> _buckets = {};

  Map<String, Map<String, Object?>> _bucket(String name) =>
      _buckets.putIfAbsent(name, () => {});

  @override
  Iterable<String> keys(String bucket) => _bucket(bucket).keys.toList();

  @override
  Map<String, Object?>? get(String bucket, String key) => _bucket(bucket)[key];

  @override
  Map<String, Map<String, Object?>> entries(String bucket) =>
      Map.of(_bucket(bucket));

  @override
  Future<void> put(
    String bucket,
    String key,
    Map<String, Object?> value,
  ) async =>
      _bucket(bucket)[key] = Map.of(value);

  @override
  Future<void> delete(String bucket, String key) async =>
      _bucket(bucket).remove(key);

  @override
  Future<void> clear(String bucket) async => _bucket(bucket).clear();
}
