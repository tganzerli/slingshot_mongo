/// Child process for `mongo_worker_spin_test.dart`, run against the lib
/// built with
/// `-DMONGO_SPIN_CAP=1 -DMONGO_SPIN_STATS`. Exit code 3 when MongoDB is
/// unreachable.
///
/// - `cut`: 100 ops on a 1-conn pool, each followed by a 1 ms pause, so every
///   30 us spin window runs out. The single pool's `[mongo-spin-stats]` line,
///   printed to stderr on close, shows the miss cut cycle.
/// - `affinity`: on a 2-conn native pool, acquire both, release the first then
///   the second, acquire again; prints `AFFINITY hot=<bool> first=<bool>`.
library;

import 'dart:ffi' as ffi;
import 'dart:io';

import 'package:slingshot_mongo/src/bindings/mongo_binding.dart';
import 'package:slingshot_mongo/src/native/mongo_lib_loader.dart';
import 'package:slingshot_mongo/src/native/mongo_native_pool.dart';
import 'package:slingshot_mongo/src/pool/mongo_connection_pool.dart';

const _uri = 'mongodb://root:123@127.0.0.1:27017/?authSource=admin';

Future<void> main(List<String> args) async {
  final b = MongoBinding(loadNativeMongo());
  b.initDartApi(ffi.NativeApi.initializeApiDLData);
  if (args.first == 'affinity') {
    final MongoNativePool pool;
    try {
      pool = MongoNativePool.create(
          binding: b,
          uri: _uri,
          maxSize: 2,
          acquireTimeout: const Duration(seconds: 5));
    } on MongoNativePoolStartupException {
      exit(3);
    }
    print(releaseOrder(pool));
    pool.destroy();
    return;
  }
  final pool = MongoConnectionPool.withBinding(
    b,
    const MongoPoolConfig(
      uri: _uri,
      minSize: 1,
      maxSize: 1,
      acquireTimeout: Duration(seconds: 5),
    ),
  );
  try {
    await pool.start();
  } on MongoNativePoolStartupException {
    exit(3);
  }
  await pool.withConnection((c) async {
    final coll = c.collection('teste', 'worker_spin');
    for (var i = 0; i < 100; i++) {
      await coll.findOne({'_id': 0});
      await Future<void>.delayed(const Duration(milliseconds: 1));
    }
  });
  await pool.close();
}

/// Acquires both conns of a 2-conn [pool], releases the first then the
/// second, and acquires again: `hot` when it gets the conn released last,
/// `first` when it gets the lowest free one.
String releaseOrder(MongoNativePool pool) {
  final a = pool.acquire();
  final c = pool.acquire();
  a.release();
  c.release();
  final again = pool.acquire();
  final line = 'AFFINITY hot=${again.ptr == c.ptr} first=${again.ptr == a.ptr}';
  again.release();
  return line;
}
