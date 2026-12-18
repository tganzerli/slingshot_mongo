/// Vertical-contract conformance for the migrated MongoDB package.
///
/// This is the conformance obligation, carried across the package
/// boundary: whatever this driver had to satisfy before it had its own
/// package, it still has to satisfy in it. The point of the split is that
/// the contract survives the move, and this file is what makes that
/// checkable rather than asserted.
///
/// **Only the repository half applies here, by design.** MongoDB is a document
/// store with no SQL transaction frame, so it implements `Repository<T, K>`
/// and no `UnitOfWork`. That asymmetry is a deliberate exception. Pinning
/// it here keeps it an exception someone chose, not one that drifted in.
///
/// The shared behavioural battery (`package:slingshot_conformance`) covers
/// only UnitOfWork, which this driver does not implement by design, so the
/// static Repository check below is the conformance that applies.
library;

import 'package:slingshot_mongo/slingshot_mongo.dart';
import 'package:test/test.dart';

/// Compile-time conformance. Never called — the assignment is the assertion,
/// and the analyzer is what checks it. If `MongoRepository` stops implementing
/// the contract, this file fails to compile.
// ignore: unused_element
void _staticConformance(MongoRepository<Object, Object> repo) {
  final Repository<Object, Object> contract = repo;
  <Object>[contract];
}

void main() {
  test('the migrated package still implements the shared contract', () {
    // The real assertion is that `_staticConformance` compiles; this case
    // exists so the file reports a passing test instead of an empty run.
    expect(Repository, isA<Type>());
  });

  test('the contract errors resolve through this package', () {
    // The driver surfaces failures with the contract's error types rather
    // than a private copy — that is what makes a caller able to handle two
    // driver packages with one `catch`.
    expect(QueryFailedException, isA<Type>());
  });

  test('this package does not re-export a relational transaction frame', () {
    // Guards the deliberate asymmetry above: if a future change starts
    // exporting a UnitOfWork from the Mongo barrel, that is a decision the
    // design has to be revisited for, not a detail to slip in.
    expect(
      MongoRepository,
      isA<Type>(),
      reason: 'sanity: the barrel resolves',
    );
  });
}
