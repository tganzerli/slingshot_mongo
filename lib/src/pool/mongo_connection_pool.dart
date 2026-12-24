/// MongoDB connection pool — Dart facade over the native pool.
///
/// Same layout as the relational pools of the family. The C pool
/// owns the connections, worker threads, and the blocking libmongoc I/O; the
/// Dart side gates with an `_inUse` counter + waiter queue so it only ever
/// calls the non-blocking `mongo_pool_acquire(0)` probe.
///
/// Unlike the relational pools, a borrowed [MongoPooledConnection] exposes
/// document operations through [collection]; there is no SQL executor.
library;

import 'dart:async';
import 'dart:collection';

import 'package:meta/meta.dart';

import '../internal/mongo_shared_binding.dart';
import '../bindings/mongo_binding.dart';
import '../decoder/bson_value.dart';
import '../diagnostics/op_phase_diagnostics.dart';
import '../mongo/mongo_collection.dart';
import '../native/mongo_native_pool.dart';

/// Static configuration for [MongoConnectionPool]. Coordinates are a single
/// MongoDB URI (e.g. `mongodb://user:pass@host:27017/?authSource=admin`).
class MongoPoolConfig {
  /// MongoDB connection string.
  final String uri;

  /// Informational only — the native pool eagerly allocates `maxSize`.
  final int minSize;

  /// Maximum connections held by the pool (= `maxSize` for the native pool).
  final int maxSize;

  /// Maximum time `acquire()` waits when every conn is checked out.
  final Duration acquireTimeout;

  /// Optional per-operation phase sink (diagnostic, experimental). When set,
  /// every `find` / `insertMany` reports its submit / wait / drain times.
  /// Null by default, which keeps the hot path free of timing.
  @experimental
  final MongoOpPhaseSink? phaseSink;

  const MongoPoolConfig({
    required this.uri,
    this.minSize = 2,
    this.maxSize = 10,
    this.acquireTimeout = const Duration(seconds: 5),
    this.phaseSink,
  })  : assert(minSize >= 0),
        assert(maxSize >= minSize),
        assert(maxSize > 0);
}

/// Thrown when [MongoConnectionPool.acquire] cannot obtain a connection
/// within [MongoPoolConfig.acquireTimeout].
class MongoPoolExhaustedException implements Exception {
  final Duration timeout;
  MongoPoolExhaustedException(this.timeout);

  @override
  String toString() =>
      'MongoPoolExhaustedException: no connection available within $timeout';
}

/// A borrowed connection from a [MongoConnectionPool]. Obtain a
/// [MongoCollection] via [collection]; return the conn via [release].
class MongoPooledConnection {
  final MongoConn _conn;
  final MongoConnectionPool _pool;
  bool _released = false;

  MongoPooledConnection._(this._conn, this._pool);

  /// A handle to `db.coll` document operations on this connection.
  MongoCollection collection(String db, String coll) =>
      MongoCollection(_conn, db, coll);

  /// The low-level typed connection (for driver internals / advanced use).
  MongoConn get raw => _conn;

  /// Returns the connection to the pool. Idempotent. An operation in progress
  /// is waited for first, for as long as it runs; later ones throw
  /// [StateError]. A cursor stream (findStream or findChunks) still open on
  /// this connection is closed, so the next borrower does not inherit its
  /// cursor; reading on from it throws [StateError].
  Future<void> release() async {
    if (_released) return;
    _released = true;
    await _conn.settle();
    // The native pool outlives every borrow.
    _conn.release();
    _pool._afterRelease();
  }

  bool get isReleased => _released;
}

/// Pool of native conns served by a single C-side `mongo_pool_t`.
///
/// Lifecycle: construct → `start()` → `acquire()` / `release()` → `close()`.
/// The FFI binding resolves automatically via the per-isolate
/// `MongoSharedBinding` singleton.
class MongoConnectionPool {
  final MongoPoolConfig config;
  final MongoBinding _binding;

  MongoNativePool? _nativePool;
  int _inUse = 0;
  final Queue<Completer<void>> _waiters = Queue();
  bool _closed = false;

  /// Completes once the native pool is destroyed (set by [close]).
  Completer<void>? _drained;

  /// Default constructor — resolves the FFI binding from the per-isolate
  /// `MongoSharedBinding` singleton.
  MongoConnectionPool(this.config) : _binding = MongoSharedBinding.instance();

  /// Internal constructor accepting an explicit [MongoBinding] — tests/bench.
  @internal
  MongoConnectionPool.withBinding(this._binding, this.config);

  int get currentSize => _nativePool == null ? 0 : config.maxSize;
  int get borrowed => _inUse;
  int get idle => _nativePool == null ? 0 : config.maxSize - _inUse;
  int get pending => _waiters.length;
  bool get isClosed => _closed;

  @internal
  MongoNativePool? get nativePool => _nativePool;

  /// Spawns the native pool (`mongo_pool_create`). Idempotent. Throws
  /// [ArgumentError] if the URI has a NUL character.
  Future<void> start() async {
    if (_closed) throw StateError('Pool is closed');
    if (_nativePool != null) return;
    _nativePool = MongoNativePool.create(
      binding: _binding,
      uri: config.uri,
      minSize: config.minSize,
      maxSize: config.maxSize,
      acquireTimeout: config.acquireTimeout,
      phaseSink: config.phaseSink,
    );
  }

  /// Acquires a connection, gating Dart-side so `_inUse <= maxSize`. Throws
  /// [MongoPoolExhaustedException] on timeout.
  Future<MongoPooledConnection> acquire() async {
    if (_closed) throw StateError('Pool is closed');
    final pool = _nativePool;
    if (pool == null) {
      throw StateError('Pool not started — call start() first');
    }

    if (_inUse < config.maxSize) {
      _inUse++;
    } else {
      final completer = Completer<void>();
      _waiters.add(completer);
      final timer = Timer(config.acquireTimeout, () {
        if (!completer.isCompleted) {
          _waiters.remove(completer);
          completer.completeError(
              MongoPoolExhaustedException(config.acquireTimeout));
        }
      });
      try {
        // On success `_afterRelease` handed this call its unit of `_inUse`.
        await completer.future;
      } finally {
        timer.cancel();
      }
    }

    // From here this call owns one unit of `_inUse`: `close()` waits for it, so
    // every exit without a connection gives it back.
    if (_closed) {
      _returnSlot();
      throw StateError('Pool is closed');
    }
    final MongoConn conn;
    try {
      conn = pool.acquire(timeout: Duration.zero);
    } on Object {
      _returnSlot();
      rethrow;
    }
    return MongoPooledConnection._(conn, this);
  }

  /// Like [MongoCollection.findStream], but the stream OWNS a pooled
  /// connection: acquired when listened to, released when the stream ends,
  /// fails or is cancelled. A paused, never-cancelled subscription holds it.
  Stream<BsonDocument> findStream(
    String db,
    String coll,
    Map<String, Object?> filter, {
    int? limit,
    Map<String, Object?>? sort,
    Map<String, Object?>? projection,
    int batchSize = 1000,
  }) async* {
    final conn = await acquire();
    try {
      yield* conn.collection(db, coll).findStream(filter,
          limit: limit,
          sort: sort,
          projection: projection,
          batchSize: batchSize);
    } finally {
      await conn.release();
    }
  }

  /// Like [MongoCollection.findChunks], with the same connection ownership as
  /// [findStream]: acquired when listened to, released when the stream ends,
  /// fails or is cancelled.
  Stream<List<BsonDocument>> findChunks(
    String db,
    String coll,
    Map<String, Object?> filter, {
    int? limit,
    Map<String, Object?>? sort,
    Map<String, Object?>? projection,
    int batchSize = 1000,
  }) async* {
    final conn = await acquire();
    try {
      yield* conn.collection(db, coll).findChunks(filter,
          limit: limit,
          sort: sort,
          projection: projection,
          batchSize: batchSize);
    } finally {
      await conn.release();
    }
  }

  /// Convenience: acquire → run [body] → release (even on error).
  Future<T> withConnection<T>(
      Future<T> Function(MongoPooledConnection conn) body) async {
    final conn = await acquire();
    try {
      return await body(conn);
    } finally {
      await conn.release();
    }
  }

  void _afterRelease() {
    if (!_closed && _waiters.isNotEmpty) {
      // Hand the unit to the oldest waiter: `_inUse` stays put, so a newcomer
      // cannot take the connection before the waiter resumes.
      _waiters.removeFirst().complete();
      return;
    }
    _returnSlot();
  }

  void _returnSlot() {
    _inUse--;
    if (_closed && _inUse == 0) _destroyNative();
  }

  void _destroyNative() {
    _nativePool?.destroy();
    _nativePool = null;
    _drained!.complete();
  }

  /// Closes the pool. New `acquire()` calls and pending waiters fail with
  /// [StateError].
  ///
  /// The native pool is destroyed once every borrowed connection came back,
  /// never before: a connection still in use would point to freed memory. If
  /// one is still out after [timeout], throws [TimeoutException] and leaves the
  /// destroy to the last release. Idempotent.
  ///
  /// Awaiting it while holding a connection, as inside [withConnection], or
  /// with a paused [findStream] or [findChunks] never cancelled, ends in that
  /// timeout.
  Future<void> close({Duration timeout = const Duration(seconds: 5)}) async {
    if (!_closed) {
      _closed = true;
      _drained = Completer<void>();
      while (_waiters.isNotEmpty) {
        _waiters.removeFirst().completeError(StateError('Pool is closed'));
      }
      if (_inUse == 0) _destroyNative();
    }
    await _drained!.future.timeout(
      timeout,
      onTimeout: () => throw TimeoutException(
          'MongoConnectionPool.close: $_inUse connection(s) still borrowed',
          timeout),
    );
  }
}
