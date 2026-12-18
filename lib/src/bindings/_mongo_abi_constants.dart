/// ABI versions expected by this Dart package for the MongoDB driver.
///
/// MUST match the macros in `native/include/native_mongo.h`:
///   - NATIVE_MONGO_ABI_VERSION_MAJOR
///   - NATIVE_MONGO_ABI_VERSION_MINOR
///
/// Independent of the ABIs of the other drivers of the family:
/// `libnative_mongo` is versioned separately. Same validation policy as
/// the other drivers:
///   - MAJOR mismatch                    -> fatal (StateError)
///   - linked.MINOR >= expected.MINOR    -> OK (forward-compat)
///   - linked.MINOR <  expected.MINOR    -> warning (non-blocking)
library;

/// Expected major version (breaking changes).
///
/// Starts at 1: an ABI family of its own, independent of the other drivers.
const int kExpectedMongoAbiMajor = 1;

/// Expected minor version (additive non-breaking changes). Reset on each
/// MAJOR bump.
///
/// 1 since 2026-07-28: adds `mongo_pool_submit_insert_many` (bulk write).
///
/// 2 since 2026-09-30: adds `mongo_pool_submit_cursor_{open,next,close}` and
/// port code 3 (chunked cursor delivery).
const int kExpectedMongoAbiMinor = 2;
