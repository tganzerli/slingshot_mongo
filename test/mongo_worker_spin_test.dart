/// Bounded spin on the native worker. After posting a reply the worker polls
/// its slot for a short
/// window before sleeping on the condvar. These tests pin the behaviour that
/// must not change: back-to-back ops on one connection stay correct, 16
/// connections in parallel stay correct (only one worker may spin at a time),
/// and closing the pool right after an op does not hang on a spinning worker.
/// The spin is off in the default build (`MONGO_SPIN_CAP 0`), where these tests
/// exercise the condvar path with the `pending` flag; to exercise the spin
/// itself, build the native lib with `-DMONGO_SPIN_CAP=1` and run this suite
/// with `MONGO_SPIN_IN_PROCESS=1`. The miss cut and affinity tests run a child
/// process on the lib in `MONGO_SPIN_STATS_LIB` and skip without it.
/// Skips if the native lib is not built or MongoDB is unreachable.
library;

import 'dart:async';
import 'dart:ffi' as ffi;
import 'dart:io';

import 'package:slingshot_mongo/src/bindings/mongo_binding.dart';
import 'package:slingshot_mongo/src/native/mongo_lib_loader.dart';
import 'package:slingshot_mongo/src/native/mongo_native_pool.dart';
import 'package:slingshot_mongo/src/pool/mongo_connection_pool.dart';
import 'package:test/test.dart';

import 'support/mongo_test_uri.dart';

import 'support/spin_probe.dart' show releaseOrder;

final _uri = mongoTestUri;
const _db = 'teste';
const _coll = 'worker_spin';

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

  Future<MongoConnectionPool?> open(int maxSize) async {
    final pool = MongoConnectionPool.withBinding(
      b,
      MongoPoolConfig(
        uri: _uri,
        minSize: maxSize < 2 ? maxSize : 2,
        maxSize: maxSize,
        acquireTimeout: const Duration(seconds: 5),
      ),
    );
    try {
      await pool.start();
    } on MongoNativePoolStartupException {
      return null;
    }
    return pool;
  }

  Future<void> seed(MongoConnectionPool pool, int n) async {
    await pool.withConnection((c) async {
      final coll = c.collection(_db, _coll);
      try {
        await coll.command({'drop': _coll});
      } on MongoOperationException {
        // ns not found on the first run.
      }
      await coll.insertMany([
        for (var i = 0; i < n; i++) {'_id': i, 'v': i * 7},
      ]);
    });
  }

  test('back-to-back ops on one connection return the right document',
      () async {
    final pool = await open(1);
    if (pool == null) {
      markTestSkipped('MongoDB not reachable');
      return;
    }
    try {
      await seed(pool, 100);
      await pool.withConnection((c) async {
        final coll = c.collection(_db, _coll);
        for (var i = 0; i < 2000; i++) {
          final id = i % 100;
          final doc = await coll.findOne({'_id': id});
          expect(doc!.getInt('v'), id * 7);
        }
      });
    } finally {
      await pool.close();
    }
  });

  test('16 connections in parallel each see their own results', () async {
    final pool = await open(16);
    if (pool == null) {
      markTestSkipped('MongoDB not reachable');
      return;
    }
    try {
      await seed(pool, 160);
      await Future.wait([
        for (var w = 0; w < 16; w++)
          pool.withConnection((c) async {
            final coll = c.collection(_db, _coll);
            for (var i = 0; i < 200; i++) {
              final id = w * 10 + i % 10;
              final doc = await coll.findOne({'_id': id});
              expect(doc!.getInt('v'), id * 7);
            }
          }),
      ]);
    } finally {
      await pool.close();
    }
  });

  test('several pools spinning at once each see their own results', () async {
    // The cap is per pool, so with the spin
    // built in up to one worker per pool spins; three pools load in parallel.
    final pools = <MongoConnectionPool>[];
    try {
      for (var p = 0; p < 3; p++) {
        final pool = await open(4);
        if (pool == null) {
          markTestSkipped('MongoDB not reachable');
          return;
        }
        pools.add(pool);
      }
      await seed(pools.first, 120);
      await Future.wait([
        for (var p = 0; p < pools.length; p++)
          for (var w = 0; w < 4; w++)
            pools[p].withConnection((c) async {
              final coll = c.collection(_db, _coll);
              for (var i = 0; i < 300; i++) {
                final id = (p * 40 + w * 10 + i) % 120;
                final doc = await coll.findOne({'_id': id});
                expect(doc!.getInt('v'), id * 7);
              }
            }),
      ]);
    } finally {
      for (final pool in pools) {
        await pool.close();
      }
    }
  });

  test('a parallel burst then sequential ops on a 16-conn pool stay correct',
      () async {
    // With the spin on, acquire prefers the conn released last (affinity);
    // the sequential phase after the burst runs on that hot conn, and the
    // burst still needs every conn at once.
    final pool = await open(16);
    if (pool == null) {
      markTestSkipped('MongoDB not reachable');
      return;
    }
    try {
      await seed(pool, 160);
      for (var round = 0; round < 3; round++) {
        await Future.wait([
          for (var w = 0; w < 16; w++)
            pool.withConnection((c) async {
              final doc =
                  await c.collection(_db, _coll).findOne({'_id': w * 10});
              expect(doc!.getInt('v'), w * 70);
            }),
        ]);
        for (var i = 0; i < 500; i++) {
          final id = i % 160;
          final doc = await pool.withConnection(
              (c) => c.collection(_db, _coll).findOne({'_id': id}));
          expect(doc!.getInt('v'), id * 7);
        }
      }
    } finally {
      await pool.close();
    }
  });

  // Spin-stats build only: the lib built
  // with -DMONGO_SPIN_CAP=1 -DMONGO_SPIN_STATS goes in MONGO_SPIN_STATS_LIB, and
  // a child process (test/support/spin_probe.dart) loads it.
  Future<ProcessResult?> probe(String mode) async {
    final lib = Platform.environment['MONGO_SPIN_STATS_LIB'];
    if (lib == null) {
      markTestSkipped('MONGO_SPIN_STATS_LIB not set');
      return null;
    }
    final r = await Process.run(
      Platform.resolvedExecutable,
      ['run', 'test/support/spin_probe.dart', mode],
      environment: {'DART_DB_CONNECTOR_MONGO_NATIVE_LIB_PATH': lib},
    );
    if (r.exitCode == 3) {
      markTestSkipped('MongoDB not reachable');
      return null;
    }
    expect(r.exitCode, 0, reason: '${r.stderr}');
    return r;
  }

  test('the miss cut runs K = 8 misses, then R = 64 skipped ops (stats build)',
      () async {
    final r = await probe('cut');
    if (r == null) return;
    // The probe opens one pool, so its process prints one stats line.
    final lines = (r.stderr as String)
        .split('\n')
        .where((l) => l.startsWith('[mongo-spin-stats]'))
        .toList();
    expect(lines, hasLength(1), reason: 'lib built without MONGO_SPIN_STATS?');
    final n = {
      for (final m in RegExp(r'(\w+)=(\d+)').allMatches(lines.single))
        m.group(1)!: int.parse(m.group(2)!)
    };
    // 100 spaced ops, every spin a miss: 8 misses, 64 cut, 8 misses, 20 cut.
    // 100 is not a multiple of other plausible cycles, so (K, R) = (8, 32) or
    // (16, 64) give other counts. Every spin must miss (1 ms pause against a
    // 30 us window); a worker descheduled past the pause would turn one into a
    // hit and break the equalities (low risk, not seen in 3/3 local runs).
    expect(n['calls'], 100);
    expect(n['hits'], 0);
    expect(n['misses'], 16);
    expect(n['backoff'], 84);
    expect(n['skipped'], 0);
  });

  test('with the spin on, acquire returns the conn released last (stats build)',
      () async {
    final r = await probe('affinity');
    if (r == null) return;
    expect((r.stdout as String).trim(), 'AFFINITY hot=true first=false');
  });

  test('default build: acquire keeps the first-free scan', () {
    final MongoNativePool pool;
    try {
      pool = MongoNativePool.create(
          binding: b,
          uri: _uri,
          maxSize: 2,
          acquireTimeout: const Duration(seconds: 5));
    } on MongoNativePoolStartupException {
      markTestSkipped('MongoDB not reachable');
      return;
    }
    try {
      final line = releaseOrder(pool);
      // Set MONGO_SPIN_IN_PROCESS=1 when this whole suite runs on a spin lib
      // (see the library comment): the affinity then shows here instead.
      if (Platform.environment['MONGO_SPIN_IN_PROCESS'] == '1') {
        markTestSkipped('spin lib loaded in-process');
        return;
      }
      expect(line, 'AFFINITY hot=false first=true');
    } finally {
      pool.destroy();
    }
  });

  test('closing the pool right after an op does not hang', () async {
    for (var round = 0; round < 20; round++) {
      final pool = await open(4);
      if (pool == null) {
        markTestSkipped('MongoDB not reachable');
        return;
      }
      await pool
          .withConnection((c) => c.collection(_db, _coll).findOne({'_id': 0}));
      // With the spin built in, the worker that served the op may still be in its
      // spin window.
      await pool.close().timeout(const Duration(seconds: 5));
    }
  });
}
