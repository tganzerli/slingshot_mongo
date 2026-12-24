/// A NUL would cut the URI on its way to C, and the options after it, such as
/// `tls=true`, would be lost. Needs the native library, not a server.
library;

import 'dart:ffi' as ffi;

import 'package:slingshot_mongo/slingshot_mongo.dart';
import 'package:slingshot_mongo/src/bindings/mongo_binding.dart';
import 'package:slingshot_mongo/src/native/mongo_lib_loader.dart';
import 'package:slingshot_mongo/src/native/mongo_native_pool.dart';
import 'package:test/test.dart';

void main() {
  MongoBinding? loaded;
  try {
    loaded = MongoBinding(loadNativeMongo());
    loaded.initDartApi(ffi.NativeApi.initializeApiDLData);
  } on StateError {
    loaded = null;
  }
  if (loaded == null) {
    test('skipped (native library not built)', () {
      markTestSkipped('libnative_mongo not available');
    });
    return;
  }
  final binding = loaded;

  // These options conflict, so a URI that reaches C whole does not open.
  const options = '?tls=true&tlsInsecure=true&tlsAllowInvalidCertificates=true';

  MongoConnectionPool poolFor(String uri) {
    final pool = MongoConnectionPool.withBinding(
        binding, MongoPoolConfig(uri: uri, minSize: 1, maxSize: 1));
    addTearDown(pool.close);
    return pool;
  }

  test('the options after a NUL are not dropped', () async {
    await expectLater(poolFor('mongodb://127.0.0.1:27017/$options').start(),
        throwsA(isA<MongoNativePoolStartupException>()));
    await expectLater(
        poolFor('mongodb://127.0.0.1:27017/\u0000$options').start(),
        throwsArgumentError);
  });

  for (final uri in [
    'mongodb://root:s3cr3t\u0000@127.0.0.1:27017/',
    'mongodb://root:s3cr3t@127.0.0.1:27017/\u0000',
    '\u0000mongodb://root:s3cr3t@127.0.0.1:27017/',
  ]) {
    test('refuses ${uri.replaceAll('\u0000', r'\0')} without repeating it',
        () async {
      await expectLater(
          poolFor(uri).start(),
          throwsA(isA<ArgumentError>().having(
              (e) => '$e',
              'message',
              allOf(contains('NUL'), isNot(contains('s3cr3t')),
                  isNot(contains('127.0.0.1'))))));
    });
  }
}
