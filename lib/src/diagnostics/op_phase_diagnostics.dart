/// Per-operation phase breakdown for the MongoDB driver.
///
/// Emitted once per **successful** `find` / `insertMany` on a `MongoConn`
/// when a [MongoOpPhaseSink] is set on `MongoPoolConfig.phaseSink`. An
/// operation that throws (aborted, write errors) emits nothing. Used to
/// decompose the driver-side latency into submit / wait / drain, mirroring
/// `QueryPhases` of the PostgreSQL driver.
///
/// All time fields are in **microseconds**. Diagnostic only: nothing here is
/// allocated on the default (null-sink) path.
library;

import 'package:meta/meta.dart';

/// The operation a [MongoOpPhases] record describes.
@experimental
enum MongoOp { find, insertMany }

/// Timing decomposition of one `MongoConn` operation, in microseconds.
///
/// [submitUs] + [waitUs] + [drainUs] ≈ the operation's latency as seen by
/// `MongoConn`. BSON encoding of the filter/documents happens above it (in
/// `MongoCollection`) and is not counted here.
@experimental
class MongoOpPhases {
  /// Which operation was measured.
  final MongoOp op;

  /// Start of the operation → the FFI submit returned. Covers blob
  /// concatenation (`insertMany`), `toNativeUtf8` of db/coll, the copy of the
  /// BSON buffers to native memory and the submit call itself.
  final int submitUs;

  /// Submit returned → the status int landed on the `ReceivePort`. Covers
  /// the hand-off to the connection's worker thread, the slot copies, the
  /// libmongoc call (network + server), the copy of each result document and
  /// the Native Port post back to the isolate.
  final int waitUs;

  /// Port message → decoded result ready. Covers `pollResult`, the result
  /// reads and the BSON decode of every returned document (or of the bulk
  /// reply).
  final int drainUs;

  /// Documents returned (`find`) or submitted (`insertMany`).
  final int docCount;

  const MongoOpPhases({
    required this.op,
    required this.submitUs,
    required this.waitUs,
    required this.drainUs,
    required this.docCount,
  });

  @override
  String toString() => 'MongoOpPhases(${op.name}: submit=${submitUs}us, '
      'wait=${waitUs}us, drain=${drainUs}us, docs=$docCount)';
}

/// Receives one [MongoOpPhases] per successful instrumented operation,
/// after the result is ready. Called synchronously on the operation's
/// isolate; keep it cheap. An exception it throws does not change the
/// operation's result: it goes to the current zone as an uncaught error.
/// In the root zone (no `runZonedGuarded`) that terminates the isolate, like
/// any other uncaught error: a broken diagnostic sink fails loudly instead of
/// skewing a measurement in silence.
@experimental
typedef MongoOpPhaseSink = void Function(MongoOpPhases phases);
