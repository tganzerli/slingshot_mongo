/// Integration tests for findChunks, the per-batch delivery of the chunked
/// cursor: the cases of mongo_cursor_stream_test.dart mirrored, plus the event
/// shapes. Against a live MongoDB (the development container); skips if the
/// native lib is not built or the pool cannot start.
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
const _coll = 'cursor_chunks';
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

  // 1. Full consumption equals find and findStream, across the chunk
  // boundaries, with one event per chunk and never an empty one.
  for (final (n, sizes) in [
    (0, <int>[]),
    (5, [5]),
    (_chunk, [_chunk]),
    (3 * _chunk, [_chunk, _chunk, _chunk]),
    (3 * _chunk + 5, [_chunk, _chunk, _chunk, 5]),
  ]) {
    test('chunks of $n docs are $sizes and equal find, in order', () async {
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
        final chunks = await coll
            .findChunks(const {}, sort: sortById, batchSize: _chunk).toList();
        expect(chunks.map((ch) => ch.length), orderedEquals(sizes));
        final flat = [for (final ch in chunks) ...ch.map((d) => d['_id'])];
        expect(flat, orderedEquals(expected));
        expect(flat, orderedEquals(streamed));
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
      final firstTwo = await coll
          .findChunks(const {}, sort: sortById, batchSize: _chunk)
          .take(2)
          .toList();
      expect(firstTwo.map((ch) => ch.length), [_chunk, _chunk]);
      expect(await openCursors(), base);
      expect(await coll.count(), 3 * _chunk);
    });
  });

  // 3. Error between chunks surfaces; the connection stays usable.
  test('a failure between chunks surfaces and leaves the connection usable',
      () async {
    if (skip()) return;
    await seed(3 * _chunk);
    await pool.withConnection((c) async {
      final coll = c.collection(_db, _coll);
      final it = StreamIterator(
          coll.findChunks(const {}, sort: sortById, batchSize: _chunk));
      expect(await it.moveNext(), isTrue);
      expect(it.current, hasLength(_chunk));
      await pool.withConnection(
          (other) => other.collection(_db, _coll).command({'drop': _coll}));
      await expectLater(it.moveNext(), throwsA(isA<MongoOperationException>()));
      expect(c.raw.hasOpenCursor, isFalse);
      expect(await coll.count(), 0);
    });
  });

  // 4. Cancel on the pool-owned stream releases the connection.
  test('cancelling the pool findChunks releases its connection', () async {
    if (skip()) return;
    await seed(3 * _chunk);
    final base = await openCursors();
    final first = Completer<void>();
    late StreamSubscription<Object?> sub;
    sub = pool
        .findChunks(_db, _coll, const {}, sort: sortById, batchSize: _chunk)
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
          coll.findChunks(const {}, sort: sortById, batchSize: _chunk));
      expect(await it.moveNext(), isTrue);
      expect(() => coll.find(const {}), throwsStateError);
      await it.cancel();
      expect(await coll.count(), 3 * _chunk);
    });
  });

  // 6. Abandoned stream: release() closes the cursor.
  test('release closes the cursor of an abandoned stream', () async {
    if (skip()) return;
    await seed(3 * _chunk);
    final base = await openCursors();
    final conn = await pool.acquire();
    final it = StreamIterator(conn
        .collection(_db, _coll)
        .findChunks(const {}, sort: sortById, batchSize: _chunk));
    expect(await it.moveNext(), isTrue); // paused here, never cancelled
    expect(await openCursors(), base + 1);
    await conn.release();
    expect(conn.raw.hasOpenCursor, isFalse);
    expect(await openCursors(), base);
    expect(pool.borrowed, 0);
  });

  // 7. A list stays valid after the next one arrives: each document is
  // decoded into Dart memory, independent of the native node pollOne frees.
  test('a delivered list survives the next chunk', () async {
    if (skip()) return;
    await seed(3 * _chunk);
    await pool.withConnection((c) async {
      final it = StreamIterator(c
          .collection(_db, _coll)
          .findChunks(const {}, sort: sortById, batchSize: _chunk));
      expect(await it.moveNext(), isTrue);
      final first = it.current;
      expect(await it.moveNext(), isTrue);
      expect(await it.moveNext(), isTrue);
      expect(identical(first, it.current), isFalse);
      expect(first.map((d) => d['_id']),
          orderedEquals([for (var i = 0; i < _chunk; i++) i]));
      expect(first.every((d) => d['pad'] == 'x' * 100), isTrue);
      await it.cancel();
    });
  });

  // 8. limit, with the same cut as findStream: no traversal after `limit`
  // documents are out.
  for (final (limit, sizes, traversals) in [
    (_chunk, [_chunk], 1),
    (3 * _chunk, [_chunk, _chunk, _chunk], 3),
    (5, [5], 1),
    (2 * _chunk + 5, [_chunk, _chunk, 5], 3),
    (4 * _chunk, [_chunk, _chunk, _chunk, 5], 4),
    (null, [_chunk, _chunk, _chunk, 5], 4),
  ]) {
    test('limit $limit: chunks $sizes in $traversals traversal(s)', () async {
      if (skip()) return;
      await seed(3 * _chunk + 5);
      final base = await openCursors();
      await pool.withConnection((c) async {
        final coll = c.collection(_db, _coll);
        final before = c.raw.debugCursorTraversals;
        final chunks = await coll.findChunks(const {},
            sort: sortById, limit: limit, batchSize: _chunk).toList();
        expect(c.raw.debugCursorTraversals - before, traversals);
        expect(chunks.map((ch) => ch.length), orderedEquals(sizes));
        expect(c.raw.hasOpenCursor, isFalse);
        expect(await openCursors(), base);
        expect(await coll.count(), 3 * _chunk + 5);
      });
    });
  }
}
