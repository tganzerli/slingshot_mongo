/// Integration tests for the result chain when a document fails to decode: the
/// node taken off the chain must still be freed, and `find` must not leave the
/// rest of the chain behind to be overwritten by the next operation. Against a
/// live MongoDB (the development container); skips if the native lib is not
/// built or the pool cannot start.
library;

import 'dart:convert';
import 'dart:ffi' as ffi;
import 'dart:typed_data';

import 'package:slingshot_mongo/src/bindings/mongo_binding.dart';
import 'package:slingshot_mongo/src/native/mongo_lib_loader.dart';
import 'package:slingshot_mongo/src/native/mongo_native_pool.dart';
import 'package:slingshot_mongo/src/pool/mongo_connection_pool.dart';
import 'package:test/test.dart';

import 'support/mongo_test_uri.dart';

final _config = MongoPoolConfig(
  uri: mongoTestUri,
  maxSize: 2,
  acquireTimeout: Duration(seconds: 3),
);
const _db = 'teste';
const _coll = 'result_chain';

/// `{_id: <id>, r: /a/}` as raw BSON. Regex (0x0B) is outside the decoder's
/// subset, so reading this document back throws a FormatException.
Uint8List _docWithRegex(int id) {
  final body = BytesBuilder()
    ..addByte(0x10) // int32
    ..add(utf8.encode('_id'))
    ..addByte(0)
    ..add((ByteData(4)..setInt32(0, id, Endian.little)).buffer.asUint8List())
    ..addByte(0x0B) // regex
    ..add(utf8.encode('r'))
    ..addByte(0)
    ..add(utf8.encode('a'))
    ..addByte(0) // pattern
    ..addByte(0); // options
  final len = 4 + body.length + 1;
  return (BytesBuilder()
        ..add(
            (ByteData(4)..setInt32(0, len, Endian.little)).buffer.asUint8List())
        ..add(body.takeBytes())
        ..addByte(0))
      .takeBytes();
}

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

  setUp(() async {
    pool = MongoConnectionPool.withBinding(b, _config);
    try {
      await pool.start();
    } on MongoNativePoolStartupException {
      reachable = false;
      return;
    }
    await pool.withConnection((c) async {
      try {
        await c.collection(_db, _coll).command({'drop': _coll});
      } on MongoOperationException {
        // "ns not found" on the first run — ignore.
      }
      final coll = c.collection(_db, _coll);
      await coll.insertOne({'_id': 0});
      await c.raw.insertOne(_db, _coll, _docWithRegex(1));
      await coll.insertOne({'_id': 2});
    });
  });

  tearDown(() async {
    if (reachable) await pool.close();
  });

  bool skip() {
    if (!reachable) markTestSkipped('MongoDB not reachable');
    return !reachable;
  }

  const sortById = {'_id': 1};

  // The connection stays usable: a find that skips the bad document
  // returns exactly the good ones.
  Future<void> expectUsable(MongoConn raw, MongoPooledConnection c) async {
    final docs = await c.collection(_db, _coll).find({
      '_id': {r'$ne': 1}
    }, sort: sortById);
    expect(docs.map((d) => d.getInt('_id')), [0, 2]);
    expect(raw.debugHeldResults, 0);
  }

  test('find: a decode error frees the taken node and the rest of the chain',
      () async {
    if (skip()) return;
    await pool.withConnection((c) async {
      final raw = c.raw;
      await expectLater(c.collection(_db, _coll).find({}, sort: sortById),
          throwsA(isA<FormatException>()));
      expect(raw.debugHeldResults, 0, reason: 'node taken off the chain');
      expect(raw.pollOne(), isNull, reason: 'rest of the chain left behind');
      await expectUsable(raw, c);
    });
  });

  test('command: a decode error in the single reply frees the node', () async {
    if (skip()) return;
    await pool.withConnection((c) async {
      final raw = c.raw;
      await expectLater(
          c.collection(_db, _coll).command({
            'find': _coll,
            'filter': {'_id': 1},
          }),
          throwsA(isA<FormatException>()));
      expect(raw.debugHeldResults, 0);
      await expectUsable(raw, c);
    });
  });

  test('findStream: a decode error frees the node and closes the cursor',
      () async {
    if (skip()) return;
    await pool.withConnection((c) async {
      final raw = c.raw;
      final seen = <int?>[];
      await expectLater(
          c.collection(_db, _coll).findStream(const {},
              sort: sortById,
              batchSize: 10).forEach((d) => seen.add(d.getInt('_id'))),
          throwsA(isA<FormatException>()));
      expect(seen, [0]);
      expect(raw.debugHeldResults, 0);
      expect(raw.hasOpenCursor, isFalse);
      await expectUsable(raw, c);
    });
  });
}
