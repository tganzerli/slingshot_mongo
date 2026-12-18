/// Tests for the optional per-operation phase sink
/// (`MongoPoolConfig.phaseSink`): one record per `find` / `insertMany`, phases
/// that fit inside the caller's wall-clock, and silence when no sink is set.
/// Runs against the development container; skips if the native lib is not built
/// or the pool cannot start.
library;

import 'dart:async';
import 'dart:ffi' as ffi;

import 'package:slingshot_mongo/src/bindings/mongo_binding.dart';
import 'package:slingshot_mongo/src/diagnostics/op_phase_diagnostics.dart';
import 'package:slingshot_mongo/src/mongo/mongo_bulk_result.dart';
import 'package:slingshot_mongo/src/native/mongo_lib_loader.dart';
import 'package:slingshot_mongo/src/native/mongo_native_pool.dart';
import 'package:slingshot_mongo/src/pool/mongo_connection_pool.dart';
import 'package:test/test.dart';

import 'support/mongo_test_uri.dart';

final _uri = mongoTestUri;
const _db = 'teste';
const _coll = 'op_phases';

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

  Future<MongoConnectionPool?> startPool(MongoOpPhaseSink? sink) async {
    final pool = MongoConnectionPool.withBinding(
        b,
        MongoPoolConfig(
          uri: _uri,
          minSize: 1,
          maxSize: 1,
          acquireTimeout: const Duration(seconds: 3),
          phaseSink: sink,
        ));
    try {
      await pool.start();
    } on MongoNativePoolStartupException {
      return null;
    }
    try {
      await pool.withConnection(
          (c) => c.collection(_db, _coll).command({'drop': _coll}));
    } on MongoOperationException {
      // ns not found — fine.
    }
    return pool;
  }

  test('find and insertMany each emit one record that fits the wall-clock',
      () async {
    final records = <MongoOpPhases>[];
    final pool = await startPool(records.add);
    if (pool == null) {
      markTestSkipped('MongoDB not reachable');
      return;
    }
    try {
      await pool.withConnection((c) async {
        final coll = c.collection(_db, _coll);
        // The drop above goes through `command`, which is not instrumented.
        expect(records, isEmpty);

        final swInsert = Stopwatch()..start();
        await coll.insertMany([
          for (var i = 0; i < 3; i++) {'_id': i, 'v': 'x$i'}
        ]);
        final insertTotal = swInsert.elapsedMicroseconds;

        final swFind = Stopwatch()..start();
        final doc = await coll.findOne({'_id': 1});
        final findTotal = swFind.elapsedMicroseconds;
        expect(doc?.getString('v'), 'x1');

        expect(records, hasLength(2));
        final ins = records[0];
        expect(ins.op, MongoOp.insertMany);
        expect(ins.docCount, 3);
        final find = records[1];
        expect(find.op, MongoOp.find);
        expect(find.docCount, 1);

        for (final (r, total) in [(ins, insertTotal), (find, findTotal)]) {
          expect(r.submitUs, greaterThanOrEqualTo(0));
          expect(r.waitUs, greaterThan(0), reason: 'a server round-trip');
          expect(r.drainUs, greaterThanOrEqualTo(0));
          expect(r.submitUs + r.waitUs + r.drainUs, lessThanOrEqualTo(total));
        }
      });
    } finally {
      await pool.close();
    }
  });

  test('a find that matches nothing reports docCount 0', () async {
    final records = <MongoOpPhases>[];
    final pool = await startPool(records.add);
    if (pool == null) {
      markTestSkipped('MongoDB not reachable');
      return;
    }
    try {
      await pool.withConnection((c) async {
        final docs = await c.collection(_db, _coll).find({'_id': -1});
        expect(docs, isEmpty);
      });
      expect(records.single.docCount, 0);
    } finally {
      await pool.close();
    }
  });

  test('a failed insertMany (duplicate key) emits nothing', () async {
    final records = <MongoOpPhases>[];
    final pool = await startPool(records.add);
    if (pool == null) {
      markTestSkipped('MongoDB not reachable');
      return;
    }
    try {
      await pool.withConnection((c) async {
        final coll = c.collection(_db, _coll);
        await coll.insertMany([
          {'_id': 1}
        ]);
        records.clear();
        await expectLater(
            coll.insertMany([
              {'_id': 1}
            ]),
            throwsA(isA<MongoBulkWriteException>()));
      });
      expect(records, isEmpty);
    } finally {
      await pool.close();
    }
  });

  test('a throwing sink does not change results; the error reaches the zone',
      () async {
    final zoneErrors = <Object>[];
    var sinkCalls = 0;
    // Only the operations run inside the guarded zone (the sink throws on
    // their call stack); every assertion runs outside it, so a TestFailure
    // is not swallowed into zoneErrors.
    final outcome = Completer<(bool, int?, String?)>();
    runZonedGuarded(() async {
      MongoConnectionPool? pool;
      try {
        pool = await startPool((_) {
          sinkCalls++;
          throw StateError('sink boom');
        });
        if (pool == null) {
          outcome.complete((false, null, null));
          return;
        }
        final (inserted, v) = await pool.withConnection((c) async {
          final coll = c.collection(_db, _coll);
          final res = await coll.insertMany([
            {'_id': 5, 'v': 'z'}
          ]);
          final doc = await coll.findOne({'_id': 5});
          return (res.insertedCount, doc?.getString('v'));
        });
        outcome.complete((true, inserted, v));
      } catch (e, st) {
        if (!outcome.isCompleted) outcome.completeError(e, st);
      } finally {
        await pool?.close();
      }
    }, (e, _) => zoneErrors.add(e));

    final (reachable, inserted, v) = await outcome.future;
    if (!reachable) {
      markTestSkipped('MongoDB not reachable');
      return;
    }
    expect(inserted, 1);
    expect(v, 'z');
    // insertMany + findOne (which goes through find): two sink calls, each
    // error reported to the zone, none replacing a result.
    expect(sinkCalls, 2);
    expect(zoneErrors, hasLength(2));
    expect(zoneErrors, everyElement(isA<StateError>()));
  });

  test('no sink: insertMany and findOne work unchanged', () async {
    final pool = await startPool(null);
    if (pool == null) {
      markTestSkipped('MongoDB not reachable');
      return;
    }
    try {
      await pool.withConnection((c) async {
        final coll = c.collection(_db, _coll);
        await coll.insertMany([
          {'_id': 7, 'v': 'y'}
        ]);
        expect((await coll.findOne({'_id': 7}))?.getString('v'), 'y');
      });
    } finally {
      await pool.close();
    }
  });
}
