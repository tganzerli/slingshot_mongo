# slingshot_mongo

[![pub package](https://img.shields.io/pub/v/slingshot_mongo.svg)](https://pub.dev/packages/slingshot_mongo)
[![pub points](https://img.shields.io/pub/points/slingshot_mongo)](https://pub.dev/packages/slingshot_mongo/score)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**A MongoDB driver for Dart backends that keeps database waits off your isolates: `libmongoc` through `dart:ffi`,
with the connection pool running in native threads.**

Each pooled connection is driven by a native thread that talks to MongoDB through `libmongoc`, the official C
driver, and completions come back through Dart native ports. A slow query occupies an OS thread, never an isolate,
so the event loop keeps serving requests under load. Documents cross the boundary as raw BSON buffers and are
decoded in place on the Dart side. Your code sees an idiomatic `async`/`await` API.

## Features

- **Native pool, async API:** `MongoConnectionPool` with acquire timeout, `withConnection` and graceful `close()`.
- **Collection operations:** `insertOne`, `insertMany` (with per-document write errors), `find`, `findOne`,
  `updateOne`, `deleteOne`, `count`, `aggregate` and raw `command`.
- **Three ways to read:** `find` for the whole list, `findChunks` to process batch by batch with memory bounded by
  the batch, `findStream` to get the first document early or stop partway.
- **Zero-copy BSON:** results are decoded in place from the native buffer; `ObjectId`, binary, dates and nested
  documents are supported.
- **Typed repository:** `MongoRepository<T, K>` implements the `Repository` contract of
  [`slingshot`](https://pub.dev/packages/slingshot).
- **Passwords masked:** connection strings are redacted in every startup exception.

There is no `UnitOfWork`: a document store has no SQL transaction frame to model, so this driver implements only
the repository half of the contract.

## Install

```sh
dart pub add slingshot_mongo
```

The app needs `libmongoc` where it runs:

| Platform | Package | Series the pre-built library links |
|---|---|---|
| macOS (Apple silicon) | `brew install mongo-c-driver` | 2.x |
| Ubuntu 24.04 / Debian | `apt install libmongoc-1.0-0` | 1.x |

The pre-built Linux library targets Ubuntu 24.04. On a distribution that ships only `libmongoc` 2.x (Ubuntu 26.04
and later), build the native library yourself (see below); the C code compiles against both series. There is no
pre-built library for macOS on Intel: Homebrew no longer supports that platform, so build the native library
yourself against a `libmongoc` you install there.

## Quickstart

```dart
import 'package:slingshot_mongo/slingshot_mongo.dart';

Future<void> main() async {
  final pool = MongoConnectionPool(const MongoPoolConfig(
    uri: 'mongodb://user:pass@127.0.0.1:27017/?authSource=admin',
    maxSize: 8,
  ));
  await pool.start();
  try {
    await pool.withConnection((conn) async {
      final products = conn.collection('shop', 'products');
      await products.insertOne({'_id': 1, 'name': 'Keyboard', 'price': 79.9});

      final doc = await products.findOne({'_id': 1});
      print(doc?.getString('name')); // Keyboard

      await for (final d in products.findStream(const {}, batchSize: 100)) {
        print(d.toMap());
      }
    });
  } finally {
    await pool.close();
  }
}
```

A complete example, with a typed repository, is in [`example/main.dart`](example/main.dart).

## The family

| Package | Role |
|---|---|
| [`slingshot`](https://pub.dev/packages/slingshot) | The contract every driver implements (`Repository`, `UnitOfWork`, errors) |
| [`slingshot_postgres`](https://pub.dev/packages/slingshot_postgres) | PostgreSQL driver on the same native architecture |
| `slingshot_mongo` | This package |

## Status

`0.x`: the API is usable and tested against MongoDB 8, and may still change between releases; the changelog says when. The native
library carries its own ABI version, checked when it loads: a different MAJOR fails fast, and an older MINOR
prints a warning.

## Diagnostics

`MongoPoolConfig.phaseSink` receives a `MongoOpPhases` record for every successful `find` and `insertMany`, with
the time spent submitting, waiting on the server and draining the result, in microseconds. It is optional and
experimental; with no sink set, nothing is timed or allocated on the hot path.

## Native library

The package needs `libnative_mongo`, a small C library that owns the pool. It is looked up, in order:

1. the path in `DART_DB_CONNECTOR_MONGO_NATIVE_LIB_PATH`, if set;
2. next to the executable, and in `lib/` of a `dart build` bundle;
3. the pre-built copy shipped in this package, for Linux on x64 and arm64 and macOS on arm64;
4. `/usr/local/lib/`;
5. the current directory, then `build/` and `native/build/` of a local checkout.

From item 2 on, each candidate must exist as a file; the system loader path (`LD_LIBRARY_PATH`, `/usr/lib`) is not searched.

To check that the library loads and matches the Dart side:

```sh
dart run tool/check_native.dart
```

### Building the native library yourself

Requires CMake ≥ 3.20, a C compiler, `pkg-config` and the `libmongoc` development files
(`brew install mongo-c-driver` or `apt install libmongoc-dev`).

```sh
cmake -S native -B native/build && cmake --build native/build
```

CMake looks for `libmongoc` 2.x first and falls back to 1.x. Run it in a clone of the repository, at the tag of
the version you use, then copy `native/build/libnative_mongo.so` or `.dylib` to `/usr/local/lib/`, or to any
stable path and point `DART_DB_CONNECTOR_MONGO_NATIVE_LIB_PATH` at it. Avoid building inside the pub cache:
`dart pub cache clean` and upgrades remove it.

## Tests

The integration tests need a MongoDB server. They read the connection string from `SLINGSHOT_MONGO_URI` and default
to `mongodb://root:123@127.0.0.1:27017/?authSource=admin`. They are skipped when the native library is not built or
the pool cannot start (for example, a malformed connection string); a server that is down fails the tests at the
first operation.

```sh
SLINGSHOT_MONGO_URI='mongodb://user:pass@localhost:27017/?authSource=admin' dart test
```

## Benchmarks and research

The architecture and its measurements against drivers in other languages are documented, with the steps to
reproduce them, in [`dart_db_connector`](https://github.com/tganzerli/dart_db_connector/blob/main/benchmarks/RESULTS.md).

## License

MIT. See [LICENSE](LICENSE).
