/// Dart wrapper around the C-side `mongo_pool_t` / `mongo_conn_t`
/// primitives declared in `native/include/mongo_pool.h`.
///
/// Same pattern as the relational drivers' native pools, but the
/// submit surface is TYPED per operation (find/insert/update/delete/command)
/// instead of a single `submit(sql)`, and each op decodes the returned BSON
/// document(s) via [BsonReader]. Failures carry the real libmongoc message
/// (`native_mongo_last_error`) as a [MongoOperationException], per the
/// error-propagation requirement: the caller must see the real message.
///
/// Notification protocol (matches `mongo_pool_worker.c`):
///   - port message int64 = 1 → success; drain via `pollResult`.
///   - port message int64 = 2 → aborted; message via `lastError` / code.
library;

import 'dart:async';
import 'dart:ffi' as ffi;
import 'dart:isolate';
import 'dart:typed_data';

import 'package:ffi/ffi.dart';
import 'package:meta/meta.dart';

import '../bindings/mongo_binding.dart';
import '../decoder/bson_reader.dart';
import '../decoder/bson_value.dart';
import '../diagnostics/op_phase_diagnostics.dart';
import '../mongo/mongo_bulk_result.dart';

/// Result codes posted by a worker after one submit completes.
class MongoWorkerPortCode {
  static const int ok = 1;
  static const int aborted = 2;

  /// Cursor ops only (ABI 1.2): the chunk was delivered AND the cursor is
  /// exhausted. The C side has already destroyed it.
  static const int okExhausted = 3;
}

/// Thrown when [MongoNativePool.create] cannot build the pool (bad URI,
/// unreachable server, failed client pop).
class MongoNativePoolStartupException implements Exception {
  /// The connection string as given, **password included**. [toString]
  /// prints it with the password masked, so logging the exception does not
  /// leak the credential; read this field only where the secret may go.
  final String uri;
  MongoNativePoolStartupException(this.uri);

  @override
  String toString() =>
      'MongoNativePoolStartupException: mongo_pool_create returned null for '
      '"${redactMongoUri(uri)}" (check MongoDB reachability and the '
      'connection string)';
}

/// [uri] with the password of `user:password@` and any `password=` query
/// option replaced by `***`, for `mongodb://` and `mongodb+srv://`.
@visibleForTesting
String redactMongoUri(String uri) => uri
    .replaceAllMapped(RegExp(r'^(mongodb(?:\+srv)?://[^:/@]*:)[^/?#]*@'),
        (m) => '${m[1]}***@')
    .replaceAllMapped(RegExp(r'([?&]password=)[^&]*', caseSensitive: false),
        (m) => '${m[1]}***');

/// Thrown when [MongoNativePool.acquire] times out.
class MongoNativePoolAcquireTimeoutException implements Exception {
  final Duration timeout;
  MongoNativePoolAcquireTimeoutException(this.timeout);

  @override
  String toString() =>
      'MongoNativePoolAcquireTimeoutException: no connection available '
      'within $timeout';
}

/// Thrown when a MongoDB operation fails, carrying the real libmongoc
/// message and numeric code (e.g. `E11000 duplicate key error`, code 11000).
class MongoOperationException implements Exception {
  final String message;
  final int code;
  MongoOperationException(this.message, {required this.code});

  @override
  String toString() => 'MongoOperationException($code): $message';
}

/// Thin handle around a `mongo_pool_t*`.
class MongoNativePool {
  final MongoBinding binding;
  final ffi.Pointer<ffi.Void> _ptr;
  final Duration _defaultAcquireTimeout;
  bool _destroyed = false;

  /// Optional per-operation phase sink (diagnostic). Null on the default
  /// path, where it costs one field read and a null test per operation.
  final MongoOpPhaseSink? phaseSink;

  ffi.Pointer<ffi.Void> get ptr => _ptr;

  MongoNativePool._(
      this.binding, this._ptr, this._defaultAcquireTimeout, this.phaseSink);

  /// Spawns a `mongo_pool_t` with `maxSize` worker threads + clients from a
  /// MongoDB [uri]. Throws [MongoNativePoolStartupException] on failure, and
  /// [ArgumentError] if [uri] has a NUL character.
  factory MongoNativePool.create({
    required MongoBinding binding,
    required String uri,
    int minSize = 0,
    required int maxSize,
    required Duration acquireTimeout,
    MongoOpPhaseSink? phaseSink,
  }) {
    // It crosses to C as a NUL-terminated string: a NUL would drop the options
    // after it, such as `tls=true`. The message does not repeat the URI, which
    // may hold the password.
    if (uri.contains('\u0000')) {
      throw ArgumentError('the URI cannot contain a NUL character');
    }
    final uriP = uri.toNativeUtf8();
    try {
      final ptr = binding.poolCreate(
          uriP, minSize, maxSize, acquireTimeout.inMilliseconds);
      if (ptr == ffi.nullptr) {
        throw MongoNativePoolStartupException(uri);
      }
      return MongoNativePool._(binding, ptr, acquireTimeout, phaseSink);
    } finally {
      malloc.free(uriP);
    }
  }

  bool get isDestroyed => _destroyed;

  MongoConn acquire({Duration? timeout}) {
    if (_destroyed) throw StateError('MongoNativePool: already destroyed');
    final effective = timeout ?? _defaultAcquireTimeout;
    final connPtr = binding.poolAcquire(_ptr, effective.inMilliseconds);
    if (connPtr == ffi.nullptr) {
      throw MongoNativePoolAcquireTimeoutException(effective);
    }
    return MongoConn._(this, connPtr);
  }

  void destroy() {
    if (_destroyed) return;
    _destroyed = true;
    binding.poolDestroy(_ptr);
  }
}

/// A borrowed handle to one of the pool's `mongo_conn_t*`. Exposes the typed
/// operations; each awaits the worker's Native Port notification, decodes the
/// BSON reply(ies), and throws [MongoOperationException] on failure.
class MongoConn {
  final MongoNativePool _pool;
  final ffi.Pointer<ffi.Void> _ptr;
  bool _released = false;

  MongoConn._(this._pool, this._ptr);

  MongoBinding get _b => _pool.binding;

  ffi.Pointer<ffi.Void> get ptr => _ptr;
  bool get isReleased => _released;

  /// An operation was sent and Dart has not read its reply yet.
  bool _busy = false;

  /// The connection is on its way back to the pool (see [settle]).
  bool _closing = false;
  Completer<void>? _idle;

  void _checkLive() {
    if (_released || _closing) throw StateError('MongoConn: already released');
  }

  // The native slot frees up before Dart reads the reply, so a second
  // operation sent in between would mix its reply with the first one's.
  void _checkReady() {
    _checkLive();
    if (_busy) {
      throw StateError('MongoConn: another operation is in progress on this '
          'connection');
    }
  }

  void _operationDone() {
    _busy = false;
    _idle?.complete();
    _idle = null;
  }

  /// Prepares the connection for its next borrower: refuses new operations,
  /// waits for the one in progress, frees the documents nobody read and
  /// closes an open cursor. Never fails.
  @internal
  Future<void> settle() async {
    if (_released) return; // through [release]: it may have a new borrower
    _closing = true;
    if (_busy) await (_idle = Completer<void>()).future;
    _freePending();
    if (!_cursorOpen) return;
    try {
      await _closeCursor();
    } catch (_) {
      // The C side closes a live cursor before the next op on this
      // connection anyway; returning it must not fail.
    }
  }

  // At most one cursor per connection (ABI 1.2). The C side would silently
  // close a live cursor before any other op; failing loudly here turns that
  // into a visible error when the cause is misuse rather than abandonment.
  bool _cursorOpen = false;

  /// Whether a chunked cursor (see [cursorOpen]) is open on this connection.
  bool get hasOpenCursor => _cursorOpen;

  /// Cursor round-trips (open, next and close) issued on this connection.
  /// Lets tests see a traversal that never reaches the server.
  @visibleForTesting
  int debugCursorTraversals = 0;

  /// The current chunk was not read to its end. A chunk that exhausted the
  /// cursor outlives [hasOpenCursor], and the reply of another operation would
  /// share the chain with it.
  bool _unread = false;

  void _checkNoCursor() {
    if (_cursorOpen || _unread) {
      throw StateError('MongoConn: a cursor stream (findStream or findChunks) '
          'is open on this connection; drain or cancel it before issuing '
          'another operation');
    }
  }

  // The names cross to C as NUL-terminated strings: a NUL would cut the name
  // and send the operation to another database or collection. The message does
  // not repeat the name, which may come from outside.
  static void _checkNames(String db, [String coll = '']) {
    if (db.contains('\u0000') || coll.contains('\u0000')) {
      throw ArgumentError(
          'a database or collection name cannot contain a NUL character');
    }
  }

  /// Raises [MongoOperationException] from the conn's last-error slot.
  Never _throwLast() {
    final msg = _b.lastError(_ptr).toDartString();
    throw MongoOperationException(
      msg.isEmpty ? 'operation aborted' : msg,
      code: _b.lastErrorCode(_ptr),
    );
  }

  /// Native result nodes taken off the chain and not yet freed. Debug-only
  /// (maintained inside `assert`); lets tests see a node orphaned by a
  /// decode that throws.
  @visibleForTesting
  int debugHeldResults = 0;

  /// Decodes the document of node [r], which the caller took off the chain
  /// with `pollResult` and therefore owns, and frees the node.
  BsonDocument _takeDoc(ffi.Pointer<ffi.Void> r) {
    assert(() {
      debugHeldResults++;
      return true;
    }());
    try {
      final view = _b.resultData(r).asTypedList(_b.resultLength(r));
      return BsonReader(view).readDocument();
    } finally {
      // Also on a decode error: the node is off the chain, nothing else
      // would free it.
      _b.clearResult(r);
      assert(() {
        debugHeldResults--;
        return true;
      }());
    }
  }

  /// Hands [phases] to [sink] without letting the sink change the
  /// operation's outcome: an exception it throws is reported to the current
  /// zone as an uncaught error instead of replacing the result.
  static void _emitPhases(MongoOpPhaseSink sink, MongoOpPhases phases) {
    try {
      sink(phases);
    } catch (e, st) {
      Zone.current.handleUncaughtError(e, st);
    }
  }

  /// Drains and decodes all pending result documents (for `find`).
  List<BsonDocument> _drainAll() {
    final out = <BsonDocument>[];
    try {
      while (true) {
        final r = _b.pollResult(_ptr);
        if (r == ffi.nullptr) break;
        out.add(_takeDoc(r));
      }
    } catch (_) {
      // The next op overwrites the chain head without freeing it, so the
      // rest of the chain goes now.
      _freePending();
      rethrow;
    }
    return out;
  }

  /// Drains and decodes exactly one pending reply document (for writes /
  /// command). Returns an empty document if none was produced.
  BsonDocument _drainOne() {
    final r = _b.pollResult(_ptr);
    if (r == ffi.nullptr) return const BsonDocument({});
    return _takeDoc(r);
  }

  /// `find` matching [filter] (BSON), with optional [opts] (BSON). Returns
  /// the matched documents.
  Future<List<BsonDocument>> find(String db, String coll, Uint8List filter,
      {Uint8List? opts, Duration timeout = Duration.zero}) async {
    _checkReady();
    _checkNoCursor();
    _checkNames(db, coll);
    final sink = _pool.phaseSink;
    final sw = sink == null ? null : (Stopwatch()..start());
    final port = ReceivePort();
    final dbP = db.toNativeUtf8();
    final collP = coll.toNativeUtf8();
    final fP = _toNative(filter);
    final oP = (opts != null) ? _toNative(opts) : ffi.nullptr;
    try {
      _busy = true;
      final dispatched = _b.submitFind(
          _ptr,
          dbP,
          collP,
          fP,
          filter.length,
          oP.cast(),
          opts?.length ?? 0,
          port.sendPort.nativePort,
          timeout.inMilliseconds);
      if (dispatched != 1) {
        throw StateError('mongo_pool_submit_find returned 0 (slot busy)');
      }
      if (sw == null) {
        final code = await port.first as int;
        if (code == MongoWorkerPortCode.aborted) _throwLast();
        return _drainAll();
      }
      final submitUs = sw.elapsedMicroseconds;
      sw.reset();
      final code = await port.first as int;
      final waitUs = sw.elapsedMicroseconds;
      sw.reset();
      if (code == MongoWorkerPortCode.aborted) _throwLast();
      final docs = _drainAll();
      _emitPhases(
          sink!,
          MongoOpPhases(
              op: MongoOp.find,
              submitUs: submitUs,
              waitUs: waitUs,
              drainUs: sw.elapsedMicroseconds,
              docCount: docs.length));
      return docs;
    } finally {
      malloc.free(dbP);
      malloc.free(collP);
      malloc.free(fP);
      if (oP != ffi.nullptr) malloc.free(oP);
      port.close();
      _operationDone();
    }
  }

  /// Inserts one BSON [document]. Returns the write reply.
  Future<BsonDocument> insertOne(String db, String coll, Uint8List document,
          {Duration timeout = Duration.zero}) =>
      _writeOneBuf(_b.submitInsertOne, db, coll, document, timeout);

  /// Deletes one document matching [selector]. Returns the reply.
  Future<BsonDocument> deleteOne(String db, String coll, Uint8List selector,
          {Duration timeout = Duration.zero}) =>
      _writeOneBuf(_b.submitDeleteOne, db, coll, selector, timeout);

  Future<BsonDocument> _writeOneBuf(
      int Function(ffi.Pointer<ffi.Void>, ffi.Pointer<Utf8>, ffi.Pointer<Utf8>,
              ffi.Pointer<ffi.Uint8>, int, int, int)
          submit,
      String db,
      String coll,
      Uint8List buf,
      Duration timeout) async {
    _checkReady();
    _checkNoCursor();
    _checkNames(db, coll);
    final port = ReceivePort();
    final dbP = db.toNativeUtf8();
    final collP = coll.toNativeUtf8();
    final bP = _toNative(buf);
    try {
      _busy = true;
      final dispatched = submit(_ptr, dbP, collP, bP, buf.length,
          port.sendPort.nativePort, timeout.inMilliseconds);
      if (dispatched != 1) {
        throw StateError('mongo submit returned 0 (slot busy)');
      }
      final code = await port.first as int;
      if (code == MongoWorkerPortCode.aborted) _throwLast();
      return _drainOne();
    } finally {
      malloc.free(dbP);
      malloc.free(collP);
      malloc.free(bP);
      port.close();
      _operationDone();
    }
  }

  /// Updates one document matching [selector] with [update]. Returns the reply.
  Future<BsonDocument> updateOne(
      String db, String coll, Uint8List selector, Uint8List update,
      {Duration timeout = Duration.zero}) async {
    _checkReady();
    _checkNoCursor();
    _checkNames(db, coll);
    final port = ReceivePort();
    final dbP = db.toNativeUtf8();
    final collP = coll.toNativeUtf8();
    final sP = _toNative(selector);
    final uP = _toNative(update);
    try {
      _busy = true;
      final dispatched = _b.submitUpdateOne(
          _ptr,
          dbP,
          collP,
          sP,
          selector.length,
          uP,
          update.length,
          port.sendPort.nativePort,
          timeout.inMilliseconds);
      if (dispatched != 1) {
        throw StateError('mongo_pool_submit_update_one returned 0 (slot busy)');
      }
      final code = await port.first as int;
      if (code == MongoWorkerPortCode.aborted) _throwLast();
      return _drainOne();
    } finally {
      malloc.free(dbP);
      malloc.free(collP);
      malloc.free(sP);
      malloc.free(uP);
      port.close();
      _operationDone();
    }
  }

  /// Inserts N BSON [docs] in one bulk operation. On success returns the
  /// [BulkWriteResult]; on partial or total failure throws a
  /// [MongoBulkWriteException] carrying the per-index write errors and the
  /// real libmongoc message. Unlike the single writes, the reply is drained
  /// even on abort (the worker always stores it) so write errors surface.
  Future<BulkWriteResult> insertMany(
      String db, String coll, List<Uint8List> docs,
      {bool ordered = true, Duration timeout = Duration.zero}) async {
    _checkReady();
    _checkNoCursor();
    _checkNames(db, coll);
    if (docs.isEmpty) return const BulkWriteResult(insertedCount: 0);

    final sink = _pool.phaseSink;
    final sw = sink == null ? null : (Stopwatch()..start());
    final bb = BytesBuilder(copy: false);
    for (final d in docs) {
      bb.add(d);
    }
    final blob = bb.toBytes();

    final port = ReceivePort();
    final dbP = db.toNativeUtf8();
    final collP = coll.toNativeUtf8();
    final bP = _toNative(blob);
    try {
      _busy = true;
      final dispatched = _b.submitInsertMany(
          _ptr,
          dbP,
          collP,
          bP,
          blob.length,
          docs.length,
          ordered ? 1 : 0,
          port.sendPort.nativePort,
          timeout.inMilliseconds);
      if (dispatched != 1) {
        throw StateError(
            'mongo_pool_submit_insert_many returned 0 (slot busy)');
      }
      final submitUs = sw?.elapsedMicroseconds ?? 0;
      sw?.reset();
      final code = await port.first as int;
      final waitUs = sw?.elapsedMicroseconds ?? 0;
      sw?.reset();
      // The worker always stores the reply (insertedCount + writeErrors),
      // so drain it regardless of the status code.
      final reply = _drainOne();
      final drainUs = sw?.elapsedMicroseconds ?? 0;
      final inserted = reply.getInt('insertedCount') ?? 0;
      final rawErrors = reply.getList('writeErrors');
      if (code == MongoWorkerPortCode.aborted ||
          (rawErrors != null && rawErrors.isNotEmpty)) {
        final msg = _b.lastError(_ptr).toDartString();
        throw MongoBulkWriteException(
          msg.isEmpty ? 'bulk insert aborted' : msg,
          code: _b.lastErrorCode(_ptr),
          insertedCount: inserted,
          writeErrors: _parseWriteErrors(rawErrors),
        );
      }
      if (sink != null) {
        _emitPhases(
            sink,
            MongoOpPhases(
                op: MongoOp.insertMany,
                submitUs: submitUs,
                waitUs: waitUs,
                drainUs: drainUs,
                docCount: docs.length));
      }
      return BulkWriteResult(insertedCount: inserted);
    } finally {
      malloc.free(dbP);
      malloc.free(collP);
      malloc.free(bP);
      port.close();
      _operationDone();
    }
  }

  /// Parses the `writeErrors[]` array of a bulk reply into typed errors.
  static List<BulkWriteError> _parseWriteErrors(List<Object?>? raw) {
    if (raw == null) return const [];
    final out = <BulkWriteError>[];
    for (final e in raw) {
      if (e is! BsonDocument) continue;
      out.add(BulkWriteError(
        e.getInt('index') ?? -1,
        e.getInt('code') ?? 0,
        e.getString('errmsg') ?? '',
      ));
    }
    return out;
  }

  /// Runs a database [command] (BSON). Returns the reply document.
  Future<BsonDocument> command(String db, Uint8List command,
      {Duration timeout = Duration.zero}) async {
    _checkReady();
    _checkNoCursor();
    _checkNames(db);
    final port = ReceivePort();
    final dbP = db.toNativeUtf8();
    final cP = _toNative(command);
    try {
      _busy = true;
      final dispatched = _b.submitCommand(_ptr, dbP, cP, command.length,
          port.sendPort.nativePort, timeout.inMilliseconds);
      if (dispatched != 1) {
        throw StateError('mongo_pool_submit_command returned 0 (slot busy)');
      }
      final code = await port.first as int;
      if (code == MongoWorkerPortCode.aborted) _throwLast();
      return _drainOne();
    } finally {
      malloc.free(dbP);
      malloc.free(cP);
      port.close();
      _operationDone();
    }
  }

  /// Opens a find cursor kept alive on this connection and delivers its first
  /// chunk of up to [chunkDocs] documents, to be read with [pollOne]. Returns
  /// true if the cursor was exhausted within that chunk. [opts] should carry
  /// `batchSize == chunkDocs`, so that one [cursorNext] costs at most one
  /// getMore. Until [pollOne] returns null or [discardPending] runs, the
  /// connection refuses other operations, even with the cursor exhausted.
  Future<bool> cursorOpen(String db, String coll, Uint8List filter,
      {Uint8List? opts,
      required int chunkDocs,
      Duration timeout = Duration.zero}) async {
    _checkReady();
    _checkNoCursor();
    _checkNames(db, coll);
    if (chunkDocs <= 0) {
      throw ArgumentError.value(chunkDocs, 'chunkDocs', 'must be positive');
    }
    debugCursorTraversals++;
    final port = ReceivePort();
    final dbP = db.toNativeUtf8();
    final collP = coll.toNativeUtf8();
    final fP = _toNative(filter);
    final oP = (opts != null) ? _toNative(opts) : ffi.nullptr;
    try {
      _busy = true;
      final dispatched = _b.submitCursorOpen(
          _ptr,
          dbP,
          collP,
          fP,
          filter.length,
          oP.cast(),
          opts?.length ?? 0,
          chunkDocs,
          port.sendPort.nativePort,
          timeout.inMilliseconds);
      if (dispatched != 1) {
        throw StateError(
            'mongo_pool_submit_cursor_open returned 0 (slot busy)');
      }
      return _settleCursor(await port.first as int);
    } finally {
      malloc.free(dbP);
      malloc.free(collP);
      malloc.free(fP);
      if (oP != ffi.nullptr) malloc.free(oP);
      port.close();
      _operationDone();
    }
  }

  /// Delivers the next chunk of the open cursor. Returns true if the cursor
  /// was exhausted within it. Drain or [discardPending] the current chunk
  /// first.
  Future<bool> cursorNext({Duration timeout = Duration.zero}) async {
    _checkReady();
    if (!_cursorOpen) throw StateError('MongoConn: no open cursor');
    debugCursorTraversals++;
    final port = ReceivePort();
    try {
      _busy = true;
      final dispatched = _b.submitCursorNext(
          _ptr, port.sendPort.nativePort, timeout.inMilliseconds);
      if (dispatched != 1) {
        throw StateError(
            'mongo_pool_submit_cursor_next returned 0 (slot busy)');
      }
      return _settleCursor(await port.first as int);
    } finally {
      port.close();
      _operationDone();
    }
  }

  /// Closes the open cursor, if any (the server-side cursor is killed). Does
  /// nothing once [settle] started: it closes the cursor itself.
  Future<void> cursorClose({Duration timeout = Duration.zero}) async {
    if (_closing || !_cursorOpen) return;
    _checkReady();
    await _closeCursor(timeout: timeout);
  }

  Future<void> _closeCursor({Duration timeout = Duration.zero}) async {
    debugCursorTraversals++;
    final port = ReceivePort();
    try {
      _busy = true;
      final dispatched = _b.submitCursorClose(
          _ptr, port.sendPort.nativePort, timeout.inMilliseconds);
      if (dispatched != 1) {
        throw StateError(
            'mongo_pool_submit_cursor_close returned 0 (slot busy)');
      }
      await port.first;
    } finally {
      _cursorOpen = false;
      port.close();
      _operationDone();
    }
  }

  /// Forgets the open cursor on the Dart side without a round-trip: frees the
  /// pending chunk and marks the connection free. The native cursor is
  /// destroyed before the next operation on this connection (the worker's
  /// lazy close), or when the pool shuts down.
  ///
  /// Only for a cursor the server has already closed, i.e. one that has
  /// delivered its whole `limit`. A cursor still open on the server would
  /// stay alive until that next operation; use [cursorClose] for it.
  void abandonCursor() {
    discardPending();
    _cursorOpen = false;
  }

  // aborted: the C side destroyed the cursor before posting; okExhausted: it
  // destroyed it after the final chunk; ok: it is still open.
  bool _settleCursor(int code) {
    _cursorOpen = code == MongoWorkerPortCode.ok;
    _unread = code != MongoWorkerPortCode.aborted;
    if (code == MongoWorkerPortCode.aborted) _throwLast();
    return code == MongoWorkerPortCode.okExhausted;
  }

  /// Decodes ONE pending document of the current chunk and frees its native
  /// node, or returns null at the end of the chunk. Decoding one at a time is
  /// what keeps the first document from waiting on the whole chunk.
  BsonDocument? pollOne() {
    _checkLive();
    final r = _b.pollResult(_ptr);
    if (r == ffi.nullptr) {
      _unread = false;
      return null;
    }
    return _takeDoc(r);
  }

  /// Frees the rest of the current chunk without decoding it (a stream
  /// cancelled mid-chunk). Does nothing once the chunk was read or the
  /// connection released: what is pending then is the reply of another
  /// operation, or belongs to the next borrower.
  void discardPending() {
    if (_released || !_unread) return;
    _freePending();
  }

  void _freePending() {
    for (var r = _b.pollResult(_ptr);
        r != ffi.nullptr;
        r = _b.pollResult(_ptr)) {
      _b.clearResult(r);
    }
    _unread = false;
  }

  void release() {
    if (_released) return;
    _released = true;
    _pool.binding.poolRelease(_pool.ptr, _ptr);
  }

  static ffi.Pointer<ffi.Uint8> _toNative(Uint8List bytes) {
    final p = malloc<ffi.Uint8>(bytes.length);
    p.asTypedList(bytes.length).setAll(0, bytes);
    return p;
  }
}
