/// The ABI check's failure message tells a user who installed from pub.dev how
/// to rebuild the native library. Loads the library only; no database needed.
library;

import 'package:slingshot_mongo/src/bindings/_mongo_abi_constants.dart';
import 'package:slingshot_mongo/src/bindings/mongo_abi_check.dart';
import 'package:slingshot_mongo/src/native/mongo_lib_loader.dart';
import 'package:test/test.dart';

void main() {
  test('a MAJOR mismatch names the full rebuild command from the package root',
      () {
    final lib = loadNativeMongo(checkAbi: false);
    expect(
      () => assertMongoAbiCompatible(
        lib,
        expectedMajor: kExpectedMongoAbiMajor + 1,
        expectedMinor: 0,
      ),
      throwsA(
        isA<StateError>().having(
          (e) => e.message,
          'message',
          contains('from the package root: cmake -S native -B native/build '
              '&& cmake --build native/build'),
        ),
      ),
    );
  });
}
