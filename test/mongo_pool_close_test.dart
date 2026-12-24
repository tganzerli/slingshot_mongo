/// The native pool is freed only after every connection came back, and a
/// connection comes back only after Dart read its last reply. The native
/// groups skip if the library is not built; the last one also needs a server.
library;

import 'dart:async';
import 'dart:collection';
import 'dart:ffi' as ffi;
import 'dart:io' show sleep;

import 'package:ffi/ffi.dart';
import 'package:slingshot_mongo/slingshot_mongo.dart';
import 'package:slingshot_mongo/src/bindings/mongo_binding.dart';
import 'package:slingshot_mongo/src/native/mongo_lib_loader.dart';
import 'package:slingshot_mongo/src/native/mongo_native_pool.dart'
    show MongoNativePoolAcquireTimeoutException;
import 'package:test/test.dart';

import 'support/mongo_test_uri.dart';

const _db = 'teste';
const _coll = 'pool_close';

MongoPoolConfig _config(String uri, {int size = 1}) =>
    MongoPoolConfig(uri: uri, minSize: 1, maxSize: size);

MongoCollection _on(MongoPooledConnection c) => c.collection(_db, _coll);

/// Every way to start an operation, with the port code of its success.
final _ops = <String, (int, Future<void> Function(MongoPooledConnection))>{
  'find': (1, (c) => _on(c).find(const {})),
  'insertOne': (1, (c) => _on(c).insertOne(const {'a': 1})),
  'updateOne': (
    1,
    (c) => _on(c).updateOne(const {}, const {
          r'$set': <String, Object?>{'a': 1}
        })
  ),
  'deleteOne': (1, (c) => _on(c).deleteOne(const {})),
  'insertMany': (
    1,
    (c) => _on(c).insertMany(const [
          {'a': 1}
        ])
  ),
  'command': (1, (c) => _on(c).command(const {'ping': 1})),
  'findStream': (3, (c) => _on(c).findStream(const {}).drain<void>()),
  'findChunks': (3, (c) => _on(c).findChunks(const {}).drain<void>()),
};

/// A pool whose operations answer when told to, one at a time. Lists in
/// [dangling] each call that got the pool or the connection after the pool
/// was destroyed.
class _FakeBinding implements MongoBinding {
  final sent = <String>[];
  final dangling = <String>[];
  bool destroyed = false;
  int capacity = 1;
  int leases = 0;
  bool get leased => leases > 0;
  bool refuse = false;

  /// Runs once, after a release and before the waiter it wakes resumes.
  void Function()? afterRelease;

  /// Reply documents on the connection, not taken by Dart yet.
  final pending = Queue<int>();

  /// Reply documents nobody freed yet.
  int unfreed = 0;

  int _node = 100;
  final _ports = <int>[];
  final _message = calloc<ffi.Int64>(8);
  final _error = 'held operation failed'.toNativeUtf8();
  final _emptyDocument = calloc<ffi.Uint8>(5)..value = 5;

  void store(int docs) {
    for (var i = 0; i < docs; i++) {
      pending.add(_node++);
      unfreed++;
    }
  }

  /// Stores [docs] documents and posts [code] for the operation in progress.
  void answer(int code, {int docs = 0}) {
    store(docs);
    _message.cast<ffi.Int32>().value = 3; // Dart_CObject_kInt64
    _message[1] = code;
    ffi.NativeApi.postCObject
        .cast<
            ffi.NativeFunction<
                ffi.Int8 Function(ffi.Int64, ffi.Pointer<ffi.Void>)>>()
        .asFunction<int Function(int, ffi.Pointer<ffi.Void>)>()(
      _ports.removeAt(0),
      _message.cast(),
    );
  }

  void _use(String call) {
    if (destroyed) dangling.add(call);
  }

  int _submit(String op, int port) {
    _use(op);
    if (destroyed || refuse || _ports.isNotEmpty) return 0;
    sent.add(op);
    _ports.add(port);
    return 1;
  }

  int Function(ffi.Pointer<ffi.Void>, ffi.Pointer<Utf8>, ffi.Pointer<Utf8>,
      ffi.Pointer<ffi.Uint8>, int, int, int) _oneBuffer(
          String op) =>
      (conn, db, coll, doc, len, port, ms) => _submit(op, port);

  int Function(ffi.Pointer<ffi.Void>, int, int) _control(String op) =>
      (conn, port, ms) => _submit(op, port);

  @override
  dynamic noSuchMethod(Invocation invocation) =>
      switch (invocation.memberName) {
        #poolCreate => (ffi.Pointer<Utf8> uri, int min, int max, int ms) =>
            ffi.Pointer<ffi.Void>.fromAddress(8),
        #poolAcquire => (ffi.Pointer<ffi.Void> pool, int ms) {
            _use('acquire');
            if (leases == capacity) return ffi.Pointer<ffi.Void>.fromAddress(0);
            return ffi.Pointer<ffi.Void>.fromAddress(16 + 8 * leases++);
          },
        #poolRelease => (ffi.Pointer<ffi.Void> p, ffi.Pointer<ffi.Void> c) {
            _use('release');
            leases--;
            final then = afterRelease;
            afterRelease = null;
            if (then != null) scheduleMicrotask(then);
          },
        #poolDestroy => (ffi.Pointer<ffi.Void> pool) {
            destroyed = true;
            unfreed -= pending.length;
            pending.clear();
          },
        #submitFind => (ffi.Pointer<ffi.Void> c,
                ffi.Pointer<Utf8> db,
                ffi.Pointer<Utf8> coll,
                ffi.Pointer<ffi.Uint8> filter,
                int filterLen,
                ffi.Pointer<ffi.Uint8> opts,
                int optsLen,
                int port,
                int ms) =>
            _submit('find', port),
        #submitInsertOne => _oneBuffer('insertOne'),
        #submitDeleteOne => _oneBuffer('deleteOne'),
        #submitUpdateOne => (ffi.Pointer<ffi.Void> c,
                ffi.Pointer<Utf8> db,
                ffi.Pointer<Utf8> coll,
                ffi.Pointer<ffi.Uint8> selector,
                int selectorLen,
                ffi.Pointer<ffi.Uint8> update,
                int updateLen,
                int port,
                int ms) =>
            _submit('updateOne', port),
        #submitInsertMany => (ffi.Pointer<ffi.Void> c,
                ffi.Pointer<Utf8> db,
                ffi.Pointer<Utf8> coll,
                ffi.Pointer<ffi.Uint8> docs,
                int len,
                int count,
                int ordered,
                int port,
                int ms) =>
            _submit('insertMany', port),
        #submitCommand => (ffi.Pointer<ffi.Void> c, ffi.Pointer<Utf8> db,
                ffi.Pointer<ffi.Uint8> command, int len, int port, int ms) =>
            _submit('command', port),
        #submitCursorOpen => (ffi.Pointer<ffi.Void> c,
                ffi.Pointer<Utf8> db,
                ffi.Pointer<Utf8> coll,
                ffi.Pointer<ffi.Uint8> filter,
                int filterLen,
                ffi.Pointer<ffi.Uint8> opts,
                int optsLen,
                int chunk,
                int port,
                int ms) =>
            _submit('cursorOpen', port),
        #submitCursorNext => _control('cursorNext'),
        #submitCursorClose => _control('cursorClose'),
        #pollResult => (ffi.Pointer<ffi.Void> c) {
            _use('pollResult');
            return ffi.Pointer<ffi.Void>.fromAddress(
                pending.isEmpty ? 0 : pending.removeFirst());
          },
        #resultData => (ffi.Pointer<ffi.Void> r) => _emptyDocument,
        #resultLength => (ffi.Pointer<ffi.Void> r) => 5,
        #clearResult => (ffi.Pointer<ffi.Void> r) {
            unfreed--;
          },
        #lastError => (ffi.Pointer<ffi.Void> c) {
            _use('lastError');
            return _error;
          },
        #lastErrorCode => (ffi.Pointer<ffi.Void> c) {
            _use('lastErrorCode');
            return 0;
          },
        _ => super.noSuchMethod(invocation),
      };
}

void main() {
  group('fake binding', () {
    late _FakeBinding binding;
    late MongoConnectionPool pool;

    setUp(() async {
      binding = _FakeBinding();
      pool = MongoConnectionPool.withBinding(binding, _config('mongodb://x'));
      await pool.start();
    });

    /// A stream on [c] that read one document of a chunk of [docs].
    Future<StreamIterator<BsonDocument>> reading(MongoPooledConnection c,
        {required int code, required int docs}) async {
      final it = StreamIterator(_on(c).findStream(const {}));
      final first = it.moveNext();
      await pumpEventQueue();
      binding.answer(code, docs: docs);
      expect(await first, isTrue);
      return it;
    }

    /// Releases [c], whose cursor is still open on the server.
    Future<void> releaseOpenCursor(MongoPooledConnection c) async {
      final releasing = c.release();
      await pumpEventQueue();
      expect(binding.sent.last, 'cursorClose');
      binding.answer(1);
      await releasing;
    }

    for (final MapEntry(key: name, value: (ok, send)) in _ops.entries) {
      for (final (code, outcome) in [(ok, 'succeeds'), (2, 'fails')]) {
        test('close() while $name runs and $outcome', () async {
          final c = await pool.acquire();
          final running = send(c).then((_) {}, onError: (_) {});
          await pumpEventQueue();
          final closing = pool.close();
          await pumpEventQueue();
          binding.answer(code);
          await running;
          await c.release();
          await closing;
          expect(binding.dangling, isEmpty);
          expect(binding.destroyed, isTrue);
        });

        test('$name runs and $outcome on a released connection, then close()',
            () async {
          final c = await pool.acquire();
          final running = send(c).then((_) {}, onError: (_) {});
          await pumpEventQueue();
          final releasing = c.release();
          final closing = pool.close();
          await pumpEventQueue();
          expect(binding.leased, isTrue, reason: 'release() must wait');
          binding.answer(code);
          await running;
          await releasing;
          await closing;
          expect(binding.dangling, isEmpty);
          expect(binding.destroyed, isTrue);
        });
      }

      test('$name after the connection was released is refused', () async {
        final c = await pool.acquire();
        await c.release();
        await expectLater(() => send(c), throwsStateError);
        expect(binding.sent, isEmpty);
        await pool.close();
      });

      test('$name is refused until Dart read the previous reply', () async {
        final c = await pool.acquire();
        final running = _on(c).find(const {});
        binding.answer(1, docs: 1); // the worker is free, Dart has not read
        await expectLater(() => send(c), throwsStateError);
        expect(await running, hasLength(1));
        expect(binding.sent, ['find']);
        await c.release();
        await pool.close();
      });
    }

    test('an idle connection released after close()', () async {
      final c = await pool.acquire();
      final closing = pool.close();
      await pumpEventQueue();
      await c.release();
      await closing;
      expect(binding.dangling, isEmpty);
      expect(binding.destroyed, isTrue);
    });

    test('a borrowed connection still works after close()', () async {
      final c = await pool.acquire();
      final closing = pool.close();
      final running = _on(c).find(const {});
      binding.answer(1, docs: 2);
      expect(await running, hasLength(2));
      await c.release();
      await closing;
      expect(binding.dangling, isEmpty);
    });

    test('close() gives up after the timeout, the last release destroys',
        () async {
      final c = await pool.acquire();
      await expectLater(pool.close(timeout: const Duration(milliseconds: 20)),
          throwsA(isA<TimeoutException>()));
      expect(binding.destroyed, isFalse);
      await c.release();
      expect(binding.destroyed, isTrue);
      await pool.close();
      expect(binding.dangling, isEmpty);
    });

    test('close() waits for every borrowed connection', () async {
      final two = _FakeBinding()..capacity = 2;
      final pool =
          MongoConnectionPool.withBinding(two, _config('mongodb://x', size: 2));
      await pool.start();
      final a = await pool.acquire();
      final b = await pool.acquire();
      final closing = pool.close();
      await a.release();
      await pumpEventQueue();
      expect(two.destroyed, isFalse);
      await b.release();
      await closing;
      expect(two.destroyed, isTrue);
      expect(two.dangling, isEmpty);
    });

    test('close() fails the waiters and waits for the borrower', () async {
      final c = await pool.acquire();
      final waiter = expectLater(pool.acquire(), throwsStateError);
      final closing = pool.close();
      await waiter;
      expect(binding.destroyed, isFalse);
      await c.release();
      await closing;
      expect(pool.borrowed, 0);
      expect(binding.destroyed, isTrue);
    });

    test('close() after a release already handed its unit to a waiter',
        () async {
      final c = await pool.acquire();
      final waiter = expectLater(pool.acquire(), throwsStateError);
      late Future<void> closing;
      binding.afterRelease = () => closing = pool.close();
      await c.release();
      await waiter;
      await closing;
      expect(pool.borrowed, 0);
      expect(binding.dangling, isEmpty);
    });

    test('a failed native acquire is not counted as borrowed', () async {
      binding.leases = 1;
      await expectLater(pool.acquire(),
          throwsA(isA<MongoNativePoolAcquireTimeoutException>()));
      expect(pool.borrowed, 0);
      await pool.close();
      expect(binding.destroyed, isTrue);
    });

    test('a newcomer does not take the connection handed to a waiter',
        () async {
      final c = await pool.acquire();
      final waiter = pool.acquire();
      late Future<MongoPooledConnection> newcomer;
      binding.afterRelease = () => newcomer = pool.acquire();
      await c.release();
      await (await waiter).release();
      await (await newcomer).release();
      expect(pool.borrowed, 0);
      await pool.close();
    });

    test('a connection returned through raw is not touched again', () async {
      final c = await pool.acquire();
      c.raw.release();
      binding.store(1); // a document of whoever has the connection now
      await c.release();
      expect(binding.pending, hasLength(1));
      await pool.close();
    });

    group('cursor stream', () {
      test('release() waits for the batch in progress and closes the cursor',
          () async {
        final c = await pool.acquire();
        final it = await reading(c, code: 1, docs: 1);
        final next = expectLater(it.moveNext(), throwsStateError);
        await pumpEventQueue();
        expect(binding.sent.last, 'cursorNext');
        final releasing = c.release();
        await pumpEventQueue();
        expect(binding.leased, isTrue, reason: 'release() must wait');
        binding.answer(1, docs: 2);
        await next;
        await pumpEventQueue();
        expect(binding.sent.last, 'cursorClose');
        binding.answer(1);
        await releasing;
        expect(binding.leased, isFalse);
        expect(binding.unfreed, 0);
        await pool.close();
      });

      test('resumed after the release, it leaves the next borrower alone',
          () async {
        final c = await pool.acquire();
        final old = await reading(c, code: 1, docs: 2);
        await releaseOpenCursor(c);
        final d = await pool.acquire();
        final current = await reading(d, code: 3, docs: 2);
        await expectLater(old.moveNext(), throwsStateError);
        expect(binding.pending, hasLength(1));
        expect(await current.moveNext(), isTrue);
        expect(await current.moveNext(), isFalse);
        await d.release();
        await pool.close();
      });

      test('cancelled after the release, it leaves the next borrower alone',
          () async {
        final c = await pool.acquire();
        final old = await reading(c, code: 1, docs: 2);
        await releaseOpenCursor(c);
        final d = await pool.acquire();
        final current = await reading(d, code: 3, docs: 2);
        await old.cancel();
        expect(binding.pending, hasLength(1));
        await current.cancel();
        await d.release();
        await pool.close();
      });

      for (final (name, use)
          in <(String, Future<void> Function(StreamIterator<BsonDocument>))>[
        ('resumed', (it) => expectLater(it.moveNext(), throwsStateError)),
        ('cancelled', (it) => it.cancel()),
      ]) {
        test('$name after the pool was destroyed', () async {
          final c = await pool.acquire();
          final it = await reading(c, code: 1, docs: 2);
          await releaseOpenCursor(c);
          await pool.close();
          expect(binding.destroyed, isTrue);
          await use(it);
          expect(binding.dangling, isEmpty);
        });
      }

      for (final MapEntry(key: name, value: (_, send)) in _ops.entries) {
        test('$name is refused while the last chunk is not read', () async {
          final c = await pool.acquire();
          final it = await reading(c, code: 3, docs: 2);
          await expectLater(() => send(c), throwsStateError);
          expect(await it.moveNext(), isTrue);
          await expectLater(() => send(c), throwsStateError);
          expect(await it.moveNext(), isFalse);
          expect(binding.sent, ['cursorOpen']);
          final running = _on(c).find(const {});
          binding.answer(1, docs: 1);
          expect(await running, hasLength(1));
          await c.release();
          await pool.close();
        });
      }

      test('cancelled with the cursor open, it frees the chunk', () async {
        final c = await pool.acquire();
        final it = await reading(c, code: 1, docs: 3);
        final cancelling = it.cancel();
        await pumpEventQueue();
        expect(binding.unfreed, 0);
        binding.answer(1);
        await cancelling;
        await c.release();
        await pool.close();
      });

      test('failed, the connection is ready', () async {
        final c = await pool.acquire();
        final failing = expectLater(_on(c).findStream(const {}).drain<void>(),
            throwsA(isA<MongoOperationException>()));
        await pumpEventQueue();
        binding.answer(2);
        await failing;
        final running = _on(c).find(const {});
        binding.answer(1, docs: 1);
        expect(await running, hasLength(1));
        await c.release();
        await pool.close();
      });

      test('cancelled in its last chunk, the connection is ready', () async {
        final c = await pool.acquire();
        final it = await reading(c, code: 3, docs: 3);
        await it.cancel();
        expect(binding.unfreed, 0);
        final running = _on(c).find(const {});
        binding.answer(1, docs: 1);
        expect(await running, hasLength(1));
        await c.release();
        await pool.close();
      });

      test('cancelled after raw.release(), it frees nothing', () async {
        final c = await pool.acquire();
        final it = await reading(c, code: 3, docs: 2);
        c.raw.release();
        await it.cancel();
        expect(binding.pending, hasLength(1));
        await c.release();
        await pool.close();
      });

      for (final (name, end) in <(
        String,
        Future<void> Function(StreamIterator<List<BsonDocument>>)
      )>[
        ('ends', (it) async => expect(await it.moveNext(), isFalse)),
        ('is cancelled', (it) => it.cancel()),
      ]) {
        test('findChunks $name after its last list, sparing a find', () async {
          final c = await pool.acquire();
          final it = StreamIterator(_on(c).findChunks(const {}));
          final first = it.moveNext();
          await pumpEventQueue();
          binding.answer(3, docs: 2);
          expect(await first, isTrue);
          final running = _on(c).find(const {});
          binding.answer(1, docs: 2); // stored, not read by Dart yet
          await end(it);
          expect(await running, hasLength(2));
          await c.release();
          await pool.close();
        });
      }

      test('abandoned in its last chunk, release() frees the rest', () async {
        final c = await pool.acquire();
        final it = await reading(c, code: 3, docs: 3);
        await c.release();
        expect(binding.unfreed, 0);
        expect(binding.sent, ['cursorOpen']);
        await expectLater(it.moveNext(), throwsStateError);
        await pool.close();
      });

      test('release() while the cancel closes the cursor', () async {
        final c = await pool.acquire();
        final it = await reading(c, code: 1, docs: 2);
        final cancelling = it.cancel();
        await pumpEventQueue();
        final releasing = c.release();
        await pumpEventQueue();
        expect(binding.leased, isTrue, reason: 'release() must wait');
        binding.answer(1);
        await cancelling;
        await releasing;
        expect(binding.sent, ['cursorOpen', 'cursorClose']);
        await pool.close();
      });

      test('cancel while release() closes the cursor', () async {
        final c = await pool.acquire();
        final it = await reading(c, code: 1, docs: 2);
        final releasing = c.release();
        await pumpEventQueue();
        await it.cancel();
        binding.answer(1);
        await releasing;
        expect(binding.sent, ['cursorOpen', 'cursorClose']);
        await pool.close();
      });

      test('release() does not fail when the cursor cannot be closed',
          () async {
        final c = await pool.acquire();
        await reading(c, code: 1, docs: 1);
        binding.refuse = true;
        await c.release();
        expect(binding.leased, isFalse);
        expect(pool.borrowed, 0);
        await pool.close();
      });
    });
  });

  MongoBinding? loaded;
  try {
    loaded = MongoBinding(loadNativeMongo());
    loaded.initDartApi(ffi.NativeApi.initializeApiDLData);
  } on StateError {
    loaded = null;
  }
  final native = loaded;

  test('native library, no server: close() while an operation fails', () async {
    if (native == null) return markTestSkipped('libnative_mongo not available');
    final pool = MongoConnectionPool.withBinding(
        native, _config('mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=300'));
    await pool.start();
    late Future<void> closing;
    await pool.withConnection((c) async {
      final running = expectLater(
          _on(c).find(const {}),
          throwsA(isA<MongoOperationException>()
              .having((e) => e.message, 'message', contains('server'))
              .having((e) => e.code, 'code', isNot(0))));
      closing = pool.close();
      await running;
    });
    await closing;
  });

  group('MongoDB', () {
    late MongoConnectionPool pool;
    late MongoConnectionPool observer;
    var skip = native == null;

    // Each document costs the server 100 ms.
    const slow = {r'$where': 'sleep(100) || true'};

    setUp(() async {
      if (skip) return;
      final uri = mongoTestUri.contains('?')
          ? '$mongoTestUri&serverSelectionTimeoutMS=3000'
          : mongoTestUri;
      pool = MongoConnectionPool.withBinding(native!, _config(uri));
      observer = MongoConnectionPool.withBinding(native, _config(uri));
      await pool.start();
      await observer.start();
      await observer.withConnection((c) async {
        try {
          await _on(c).command(const {'ping': 1});
        } on MongoOperationException {
          skip = true;
          return;
        }
        try {
          await _on(c).command(const {'drop': _coll});
        } on MongoOperationException {
          // ns not found on the first run.
        }
        await _on(c).insertMany([
          for (var i = 0; i < 3; i++) {'_id': i}
        ]);
      });
    });

    tearDown(() async {
      if (native == null) return;
      await pool.close();
      await observer.close();
    });

    void check(String name, Future<void> Function() body) {
      test(name, () async {
        if (skip) return markTestSkipped('MongoDB not reachable');
        await body();
      });
    }

    check('close() while a find runs: the caller gets its documents', () async {
      late Future<void> closing;
      await pool.withConnection((c) async {
        final running = _on(c).find(slow);
        closing = pool.close();
        expect(await running, hasLength(3));
      });
      await closing;
    });

    check('a write after close() is durable', () async {
      late Future<void> closing;
      await pool.withConnection((c) async {
        closing = pool.close();
        await _on(c).insertOne(const {'_id': 9});
      });
      await closing;
      await observer.withConnection((c) async {
        expect(await _on(c).findOne(const {'_id': 9}), isNotNull);
      });
    });

    check('a connection released with a find running is ready when borrowed',
        () async {
      late Future<List<BsonDocument>> running;
      final first = pool.withConnection((c) async {
        running = _on(c).find(slow);
      });
      await pool.withConnection((c) async {
        expect(await _on(c).findOne(const {'_id': 1}), isNotNull);
      });
      expect(await running, hasLength(3));
      await first;
    });

    check('a stream in its last batch keeps its documents', () async {
      await pool.withConnection((c) async {
        final it = StreamIterator(_on(c).findStream(const {}));
        expect(await it.moveNext(), isTrue);
        await expectLater(() => _on(c).find(const {}), throwsStateError);
        expect(await it.moveNext(), isTrue);
        expect(await it.moveNext(), isTrue);
        expect(await it.moveNext(), isFalse);
        expect(await _on(c).count(), 3);
      });
    });

    check('findChunks ending does not discard the reply of a find', () async {
      await pool.withConnection((c) async {
        final it = StreamIterator(_on(c).findChunks(const {}));
        expect(await it.moveNext(), isTrue);
        final running = _on(c).find(const {});
        sleep(const Duration(milliseconds: 200)); // the reply gets stored
        expect(await it.moveNext(), isFalse);
        expect(await running, hasLength(3));
      });
    });

    check('a connection released with a batch in progress is ready too',
        () async {
      late Future<void> next;
      final first = pool.withConnection((c) async {
        final it = StreamIterator(_on(c).findStream(slow, batchSize: 1));
        expect(await it.moveNext(), isTrue);
        next = expectLater(it.moveNext(), throwsStateError);
        await pumpEventQueue(); // the next batch is on its way
      });
      await pool.withConnection((c) async {
        expect(await _on(c).find(const {}), hasLength(3));
      });
      await next;
      await first;
    });
  });
}
