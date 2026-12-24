/// MongoDB driver for Dart backends: `dart:ffi` over `libmongoc`.
///
/// While the package is `0.x` the API may still change between releases; the
/// changelog says when.
///
/// The vertical: a native thread/connection pool in C owns the `libmongoc`
/// clients, each worker blocks on its own operation, and the completion comes
/// back over a Dart Native Port, so the Dart isolate never blocks. Documents
/// cross the boundary as raw BSON buffers and are decoded zero-copy on the
/// Dart side.
///
/// What this package deliberately does **not** have is a `UnitOfWork`: a
/// document store has no SQL transaction frame to model. It implements
/// [Repository] from the contract package, which is the piece that
/// generalises across stores.
///
/// Requires `libnative_mongo`. A pre-built copy ships for Linux (x64, arm64)
/// and macOS (arm64); to build it from `native/` in this package:
///
/// ```
/// cmake -S native -B native/build && cmake --build native/build
/// ```
library;

export 'package:slingshot/slingshot.dart' show QueryFailedException, Repository;

export 'src/decoder/bson_value.dart' show BsonDocument, ObjectId;
export 'src/diagnostics/op_phase_diagnostics.dart'
    show MongoOp, MongoOpPhaseSink, MongoOpPhases;
export 'src/mongo/mongo_bulk_result.dart'
    show BulkWriteError, BulkWriteResult, MongoBulkWriteException;
export 'src/mongo/mongo_collection.dart' show MongoCollection;
export 'src/mongo/mongo_repository.dart' show MongoRepository;
export 'src/native/mongo_native_pool.dart' show MongoOperationException;
export 'src/pool/mongo_connection_pool.dart'
    show
        MongoConnectionPool,
        MongoPoolConfig,
        MongoPoolExhaustedException,
        MongoPooledConnection;
