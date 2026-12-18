/// Resolves `libnative_mongo.{dylib,so,dll}` and validates its ABI.
///
/// All the path-walking lives in the contract package
/// (`library_resolver.dart`); what stays here is what is actually specific to
/// this driver — the filenames, the environment variable, the package name
/// under which a shipped binary is looked up, and the ABI pair.
///
/// **Internal helper.** Consumers should not call this directly:
/// [MongoConnectionPool] resolves the binding through the per-isolate
/// `MongoSharedBinding` singleton. It stays exported inside the package
/// because the tests need direct access.
library;

import 'dart:ffi' as ffi;

import 'package:slingshot/slingshot.dart';
import 'package:meta/meta.dart';

import '../bindings/_mongo_abi_constants.dart';
import '../bindings/mongo_abi_check.dart';

const LibNames _mongoNames = (
  macOS: 'libnative_mongo.dylib',
  linux: 'libnative_mongo.so',
  windows: 'native_mongo.dll',
);

const String _mongoEnvOverride = 'DART_DB_CONNECTOR_MONGO_NATIVE_LIB_PATH';

/// Build directories checked last, so the in-repo CMake cycle keeps working.
/// The last two entries cover an older shared-tree layout.
const List<String> _devPaths = [
  'build',
  'native/build',
  '../native/build',
  'packages/slingshot_mongo/native/build',
  'native/c/build',
  '../native/c/build',
];

@internal
ffi.DynamicLibrary loadNativeMongo({
  String? overridePath,
  bool checkAbi = true,
}) {
  final lib = openDriverLibrary(
    names: _mongoNames,
    envOverride: _mongoEnvOverride,
    packageName: 'slingshot_mongo',
    overridePath: overridePath,
    extraDevPaths: _devPaths,
    buildHint: 'cmake -S packages/slingshot_mongo/native '
        '-B packages/slingshot_mongo/native/build && '
        'cmake --build packages/slingshot_mongo/native/build',
  );
  if (checkAbi) {
    assertMongoAbiCompatible(
      lib,
      expectedMajor: kExpectedMongoAbiMajor,
      expectedMinor: kExpectedMongoAbiMinor,
    );
  }
  return lib;
}
