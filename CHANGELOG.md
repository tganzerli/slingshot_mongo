# Changelog

All notable changes to this package are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the package uses
[semantic versioning](https://semver.org/). The native library `libnative_mongo`
carries its own ABI version (`MAJOR.MINOR`), checked when it loads.

## 0.1.2

**Security and memory fixes; update.** With `slingshot_mongo_assets`, upgrade it to 0.1.0+2 too: 0.1.0+1 accepts no
driver newer than 0.1.1, so an app that depends on it stays without these fixes. The native library is the same as in
0.1.1.

**`close()` behaves differently**, see below. Code that only calls it still compiles; a class that implements
`MongoConnectionPool`, or extends it and overrides `close()`, such as a test double, has to add the `timeout`
parameter.

### Changed

- `MongoConnectionPool.close()` waits for the borrowed connections, 5 s by default (new `timeout` parameter), and then
  throws `TimeoutException`; the last release destroys the native pool. Awaiting it while holding a connection, for
  example inside `withConnection`, or with a paused cursor stream never cancelled, ends in that timeout. A second
  `close()`, which returned at once, now waits the same way.
- `MongoPooledConnection.release()` waits for the operation in progress, for as long as it runs.
- While a `MongoCollection.findStream` is open, other operations on its connection throw `StateError` in the last batch
  too, as documented. Code that used the same connection inside the `await for` ran when the result had fewer documents
  than `batchSize`; it now throws. Use another connection there, or `find`.

### Fixed

- **Security:** a document key with a NUL character, or an `ObjectId` that did not have 12 bytes, could add fields the
  caller never wrote, and the server accepted them. Both now throw `ArgumentError` before anything is sent. Update if
  external data can become a key or the bytes of an `ObjectId`.
- **Security:** a database or collection name with a NUL character was cut at it, so the operation read or changed
  another collection or database. It now throws `ArgumentError` before the operation is sent. In `count` and `aggregate`
  the server refuses a NUL in the collection name, as before; `command` does not send that name. Update if a name can
  come from external text.
- **Security:** a connection URI with a NUL character was cut at it, so the options after it, such as `tls=true`, were
  dropped with no error. `MongoConnectionPool.start()` now throws `ArgumentError`. Update if external text can reach the
  URI.
- The error for a value of an unsupported type no longer repeats the document key.
- The library documentation said there was no query injection surface, which is false for external keys, maps and
  expressions. The documentation of `MongoCollection` now says what is safe.
- `MongoConnectionPool.close()` with a connection still borrowed freed memory that was still in use. A `find` in
  progress came back empty, with success, an error lost its message, a later operation might never complete, and
  releasing the connection wrote to freed memory.
- A connection released with an operation in progress went back to the pool busy, and the next borrower failed with
  "slot busy". The next borrower could also get, or lose, documents of a cursor stream of the previous one: such a
  stream now throws `StateError` when it is read after the release.
- A second operation sent on a connection after the first one finished in the native worker, but before Dart handled its
  reply, is now refused with `StateError`; it was accepted and could mix the two replies.
- An operation sent while a `findStream` was in its last batch silently mixed the two results: the stream ended early or
  returned the documents of the other operation, which came back empty. An operation in progress as a `findChunks`
  ended, after its last list, could come back empty too.
- An `acquire()` that arrived as a connection was released could take it from the call already waiting for it, which
  then blocked the isolate for up to `acquireTimeout`, failed, and left the pool one connection short.
- Releasing a connection whose cursor stream was abandoned in its last batch leaked the documents not read.
- The message for an incompatible native ABI still said only
  `cmake --build native/build`, which fails on a fresh install because
  `native/build` does not exist yet. It now gives the full command,
  `cmake -S native -B native/build && cmake --build native/build`. Both this
  message and the one for a missing library now say to run it from the
  package root.

## 0.1.1

First release on pub.dev.

### Fixed

- The messages shown when the native library is missing or has an incompatible
  ABI gave CMake paths of the development repository; they now give paths
  relative to the package (`cmake -S native -B native/build`).
- The README says how to point the package at a library built locally.

## 0.1.0

First public release.

### Added

- Pre-built native library for Linux (x64, arm64) and macOS (arm64), ABI 1.2.
  No pre-built copy for macOS on Intel: build it from `native/`.
- `tool/check_native.dart` to check that the native library loads and matches
  the Dart side.
- The integration tests read the connection string from `SLINGSHOT_MONGO_URI`.

### Requirements

- `libmongoc` where the app runs: the macOS library links the 2.x series
  (`brew install mongo-c-driver`), the Linux library links the 1.x series of
  Ubuntu 24.04 (`apt install libmongoc-1.0-0`).

## 0.0.2

- Fix: `Uint8List` values are now written as BSON binary (type `0x05`,
  subtype `0`), as documented. Previously the `List` branch matched first and
  wrote them as an array of int32, one element per byte.
- **Breaking:** documents written by 0.0.1 with `Uint8List` fields still hold
  an array on the server and read back as `List<int>`, not `Uint8List`.
  Re-write those documents to convert them to binary.

## 0.0.1

- Initial version.
