/// Runtime ABI validation between the loaded `libnative_mongo` and this
/// package.
///
/// The policy — MAJOR mismatch is fatal, a lower linked MINOR only warns — is
/// the contract's, and lives in `assertNativeAbiCompatible`
/// (the project's ABI runtime-check policy). What belongs to this driver is
/// the symbol it calls and the numbers it expects.
///
/// Part of the versioned ABI contract. Any change here must
/// be paired with `native/include/native_mongo.h`.
library;

import 'dart:ffi' as ffi;

import 'package:slingshot/slingshot.dart';

/// Rebuild command shown in the ABI and missing-library messages. Relative
/// to the package root: `native/build` does not exist before the configure
/// step, so the build step alone fails on a fresh install.
const String mongoBuildHint = 'from the package root: '
    'cmake -S native -B native/build && cmake --build native/build';

/// Reads `native_mongo_abi_version()` from [lib] and compares against the
/// expected major/minor. Throws [StateError] on MAJOR mismatch. Returns a
/// `(major, minor)` record of the linked library.
({int major, int minor}) assertMongoAbiCompatible(
  ffi.DynamicLibrary lib, {
  required int expectedMajor,
  required int expectedMinor,
}) =>
    assertNativeAbiCompatible(
      lib,
      symbol: 'native_mongo_abi_version',
      expectedMajor: expectedMajor,
      expectedMinor: expectedMinor,
      libraryLabel: 'libnative_mongo',
      constantsHint:
          'kExpectedMongoAbiMajor in lib/src/bindings/_mongo_abi_constants.dart',
      buildHint: mongoBuildHint,
    );
