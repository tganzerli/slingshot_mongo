/// Integration tests for the chunked cursor (ABI MINOR 1.2): findStream on a
/// borrowed connection and on the pool, against a live MongoDB (the development
/// container). Skips if the native lib is not built or the pool cannot
/// start, like mongo_driver_test.dart. The `limit` cases are mirrored in
/// mongo_cursor_chunks_test.dart.
library;

import 'dart:async';
import 'dart:ffi' as ffi;

import 'package:slingshot_mongo/src/bindings/mongo_binding.dart';
import 'package:slingshot_mongo/src/decoder/bson_value.dart';
import 'package:slingshot_mongo/src/native/mongo_lib_loader.dart';
import 'package:slingshot_mongo/src/native/mongo_native_pool.dart';
import 'package:slingshot_mongo/src/pool/mongo_connection_pool.dart';
import 'package:test/test.dart';

import 'support/mongo_test_uri.dart';

final _config = MongoPoolConfig(
  uri: mongoTestUri,
  maxSize: 3,
  acquireTimeout: Duration(seconds: 3),
);
const _db = 'teste';
const _coll = 'cursor_stream';
const _chunk = 10;

void main() {
  MongoBinding? binding;
  try {
    binding = MongoBinding(loadNativeMongo());
    binding.initDartApi(ffi.NativeApi.initializeApiDLData);
  } on StateError {
    binding = null;
  }

  if (binding == null) {
    test('skipped (native library not built)', () {
      markTestSkipped('libnative_mongo not available');
    });
    return;
  }

  final b = binding;
  late MongoConnectionPool pool;
  var reachable = true;

  // Open cursors on this file's collection, read on its own connection: the
  // measure of whether a stream left a cursor behind. Counted by namespace
  // through $currentOp (idle cursors included), not serverStatus's global
  // counter, so test files running in parallel against the same server do
  // not see each other's cursors.
  Future<int> openCursors() => pool.withConnection((c) async {
        final reply = await c.collection('admin', 'x').command({
          'aggregate': 1,
          'pipeline': [
            {
              r'$currentOp': {'idleCursors': true, 'allUsers': true}
            },
            {
              r'$match': {
                'ns': '$_db.$_coll',
                'cursor': {r'$exists': true},
              }
            },
            {r'$count': 'n'},
          ],
          'cursor': <String, Object?>{},
        });
        final batch = reply.getDocument('cursor')!.getList('firstBatch')!;
        return batch.isEmpty ? 0 : (batch.first as BsonDocument).getInt('n')!;
      });

  Future<void> seed(int n) => pool.withConnection((c) async {
        final coll = c.collection(_db, _coll);
        if (n > 0) {
          await coll.insertMany([
            for (var i = 0; i < n; i++) {'_id': i, 'pad': 'x' * 100}
          ]);
        }
      });

  setUp(() async {
    pool = MongoConnectionPool.withBinding(b, _config);
    try {
      await pool.start();
    } on MongoNativePoolStartupException {
      reachable = false;
      return;
    }
    try {
      await pool.withConnection(
          (c) => c.collection(_db, _coll).command({'drop': _coll}));
    } on MongoOperationException {
      // "ns not found" on the first run — ignore.
    }
  });

  tearDown(() async {
    await pool.close();
  });

  bool skip() {
    if (!reachable) markTestSkipped('MongoDB not reachable');
    return !reachable;
  }

  const sortById = {'_id': 1};

  // 1. Full consumption equals find, across the chunk boundaries: empty,
  // below one chunk, exactly one chunk (the S2 boundary, where only an extra
  // empty chunk can reveal the end), a multiple, and a non-multiple.
  for (final n in [0, 5, _chunk, 3 * _chunk, 3 * _chunk + 5]) {
    test('full stream of $n docs equals find, in order', () async {
      if (skip()) return;
      await seed(n);
      await pool.withConnection((c) async {
        final coll = c.collection(_db, _coll);
        final expected =
            (await coll.find(const {}, sort: sortById)).map((d) => d['_id']);
        final streamed = await coll
            .findStream(const {}, sort: sortById, batchSize: _chunk)
            .map((d) => d['_id'])
            .toList();
        expect(streamed, orderedEquals(expected));
        expect(streamed, hasLength(n));
        // The connection is usable again afterwards.
        expect(await coll.count(), n);
      });
    });
  }

  // 2. Partial consumption closes the cursor on the server.
  test('take(n) closes the server cursor and frees the connection', () async {
    if (skip()) return;
    await seed(3 * _chunk);
    final base = await openCursors();
    await pool.withConnection((c) async {
      final coll = c.collection(_db, _coll);
      final firstFew = await coll
          .findStream(const {}, sort: sortById, batchSize: _chunk)
          .take(_chunk + 3) // stops mid-chunk 2
          .toList();
      expect(firstFew, hasLength(_chunk + 3));
      expect(await openCursors(), base);
      expect(await coll.count(), 3 * _chunk);
    });
  });

  // 3. Error mid-stream. The cursor id is not exposed, so another
  // connection drops the collection between chunks: the next getMore fails
  // and the error reaches the consumer; the connection stays usable.
  test('a failure between chunks surfaces and leaves the connection usable',
      () async {
    if (skip()) return;
    await seed(3 * _chunk);
    await pool.withConnection((c) async {
      final coll = c.collection(_db, _coll);
      final it = StreamIterator(
          coll.findStream(const {}, sort: sortById, batchSize: _chunk));
      for (var i = 0; i < _chunk; i++) {
        expect(await it.moveNext(), isTrue);
      }
      await pool.withConnection(
          (other) => other.collection(_db, _coll).command({'drop': _coll}));
      await expectLater(it.moveNext(), throwsA(isA<MongoOperationException>()));
      expect(c.raw.hasOpenCursor, isFalse);
      expect(await coll.count(), 0);
    });
  });

  // 4. Cancel on the pool-owned stream: the connection goes back and the
  // server cursor is gone.
  test('cancelling the pool findStream releases its connection', () async {
    if (skip()) return;
    await seed(3 * _chunk);
    final base = await openCursors();
    final first = Completer<void>();
    late StreamSubscription<Object?> sub;
    sub = pool
        .findStream(_db, _coll, const {}, sort: sortById, batchSize: _chunk)
        .listen((_) {
      if (!first.isCompleted) first.complete();
    });
    await first.future;
    expect(pool.borrowed, 1);
    await sub.cancel();
    expect(pool.borrowed, 0);
    expect(await openCursors(), base);
    final again = await pool.acquire();
    await again.release();
  });

  // 5. Misuse: another op on the connection while the stream is open.
  test('an operation interleaved with an open stream throws StateError',
      () async {
    if (skip()) return;
    await seed(3 * _chunk);
    await pool.withConnection((c) async {
      final coll = c.collection(_db, _coll);
      final it = StreamIterator(
          coll.findStream(const {}, sort: sortById, batchSize: _chunk));
      expect(await it.moveNext(), isTrue);
      expect(() => coll.find(const {}), throwsStateError);
      await it.cancel();
      expect(await coll.count(), 3 * _chunk);
    });
  });

  // 6. Abandoned stream: paused and never cancelled, then the connection is
  // released. release() closes the cursor so the next borrower is clean.
  test('release closes the cursor of an abandoned stream', () async {
    if (skip()) return;
    await seed(3 * _chunk);
    final base = await openCursors();
    final conn = await pool.acquire();
    final it = StreamIterator(conn
        .collection(_db, _coll)
        .findStream(const {}, sort: sortById, batchSize: _chunk));
    expect(await it.moveNext(), isTrue); // paused here, never cancelled
    expect(await openCursors(), base + 1);
    await conn.release();
    expect(conn.raw.hasOpenCursor, isFalse);
    expect(await openCursors(), base);
    expect(pool.borrowed, 0);
  });

  // 7. limit. Once `limit` documents are out the server has closed its
  // cursor, so the stream must not ask for another chunk. Before the cut, a
  // limit that is an exact multiple of the chunk cost one extra, empty
  // traversal; the other shapes are unchanged. The skipped traversal never
  // reaches the server, so it is counted on the Dart side.
  for (final (limit, traversals) in [
    (_chunk, 1), // was 2
    (3 * _chunk, 3), // was 4
    (5, 1), // below one chunk: the chunk comes back short
    (2 * _chunk + 5, 3), // not a multiple: the last chunk is short
    (4 * _chunk, 4), // above n = 35: the stream ends by exhaustion
    (null, 4), // no limit
  ]) {
    test('limit $limit: equals find in $traversals traversal(s)', () async {
      if (skip()) return;
      await seed(3 * _chunk + 5);
      final base = await openCursors();
      await pool.withConnection((c) async {
        final coll = c.collection(_db, _coll);
        final expected =
            (await coll.find(const {}, sort: sortById, limit: limit))
                .map((d) => d['_id']);
        final before = c.raw.debugCursorTraversals;
        final streamed = await coll
            .findStream(const {},
                sort: sortById, limit: limit, batchSize: _chunk)
            .map((d) => d['_id'])
            .toList();
        expect(c.raw.debugCursorTraversals - before, traversals);
        expect(streamed, orderedEquals(expected));
        expect(c.raw.hasOpenCursor, isFalse);
        expect(await openCursors(), base);
        // The next op on the connection runs after the native lazy close.
        expect(await coll.count(), 3 * _chunk + 5);
      });
    });
  }

  // 8. The cut applied on a pool-owned stream: release() has no cursor left
  // to close and the next borrower of the connection is clean.
  test('pool findStream with an exact-multiple limit releases cleanly',
      () async {
    if (skip()) return;
    await seed(3 * _chunk);
    final base = await openCursors();
    final ids = await pool
        .findStream(_db, _coll, const {},
            sort: sortById, limit: 2 * _chunk, batchSize: _chunk)
        .map((d) => d['_id'])
        .toList();
    expect(ids, orderedEquals([for (var i = 0; i < 2 * _chunk; i++) i]));
    expect(pool.borrowed, 0);
    expect(await openCursors(), base);
    await pool.withConnection((c) async {
      expect(await c.collection(_db, _coll).count(), 3 * _chunk);
    });
  });
}
