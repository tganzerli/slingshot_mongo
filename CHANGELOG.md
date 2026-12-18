# Changelog

All notable changes to this package are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the package uses
[semantic versioning](https://semver.org/). The native library `libnative_mongo`
carries its own ABI version (`MAJOR.MINOR`), checked when it loads.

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
