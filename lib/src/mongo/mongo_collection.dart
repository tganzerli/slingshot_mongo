/// MongoDB collection operations — the document-model counterpart of the
/// relational SQL executor.
///
/// Takes plain Dart maps / [BsonDocument]s, encodes them to BSON via
/// [BsonWriter], dispatches through a pooled [MongoConn], and decodes the
/// BSON reply(ies). This is where the abstraction visibly DIVERGES from the
/// relational drivers: there is no `execute(sql)` — the operation IS the
/// method (insertOne/find/updateOne/deleteOne/aggregate/count). That
/// divergence is a place where the document model departs from the
/// relational surface.
library;

import 'dart:typed_data';

import '../decoder/bson_value.dart';
import '../decoder/bson_writer.dart';
import '../native/mongo_native_pool.dart';
import 'mongo_bulk_result.dart';

/// Handle to a `db.coll` bound to one pooled [MongoConn].
///
/// SECURITY: an external `String` is plain data only as the value of a field
/// (`{'name': s}`), not inside `$expr` or a pipeline. Never take a key, a
/// filter, an update or a pipeline from outside: `{r'$ne': null}` where text
/// was expected becomes an operator. Check the type of external data first.
class MongoCollection {
  final MongoConn _conn;
  final String db;
  final String coll;

  MongoCollection(this._conn, this.db, this.coll);

  /// Inserts [document]. Returns the write reply (e.g. `insertedCount`).
  Future<BsonDocument> insertOne(Map<String, Object?> document) {
    return _conn.insertOne(db, coll, BsonWriter.encodeDocument(document));
  }

  /// Inserts [documents] in one bulk operation (F1-Mongo). Returns a
  /// [BulkWriteResult] on success; throws [MongoBulkWriteException] on a
  /// partial or total failure, carrying the per-index write errors and the
  /// real libmongoc message. With [ordered] (default `true`) the server stops
  /// at the first error; `ordered: false` continues and reports every error.
  /// An empty list is a no-op returning `insertedCount: 0`.
  Future<BulkWriteResult> insertMany(List<Map<String, Object?>> documents,
      {bool ordered = true}) {
    return _conn.insertMany(
      db,
      coll,
      [for (final d in documents) BsonWriter.encodeDocument(d)],
      ordered: ordered,
    );
  }

  /// Finds documents matching [filter] (default: all). [limit], [sort],
  /// [projection] and [batchSize] map to the corresponding find options.
  ///
  /// [batchSize] does not change the result: the worker still drains the
  /// cursor in full and the whole list is materialized. What it changes is
  /// how many `getMore` round-trips the server needs to deliver it,
  /// `ceil(n / batchSize)`. That knob is MongoDB-specific — a batch is a unit
  /// of the wire protocol here, with no analogue on the common relational
  /// surface — so it lives in this driver and not in the shared contract.
  ///
  /// Choosing a read: [find] when the caller wants the whole list (the
  /// default); [findChunks] to process the result batch by batch with peak
  /// memory bounded by the batch; [findStream] to get the first document as
  /// early as possible or to stop partway. `findStream(...).toList()` is
  /// slower than [find] for the same list: it pays one event per document.
  Future<List<BsonDocument>> find(
    Map<String, Object?> filter, {
    int? limit,
    Map<String, Object?>? sort,
    Map<String, Object?>? projection,
    int? batchSize,
  }) {
    Uint8List? optsBson;
    if (limit != null ||
        sort != null ||
        projection != null ||
        batchSize != null) {
      final opts = <String, Object?>{};
      if (limit != null) opts['limit'] = limit;
      if (sort != null) opts['sort'] = sort;
      if (projection != null) opts['projection'] = projection;
      if (batchSize != null) opts['batchSize'] = batchSize;
      optsBson = BsonWriter.encodeDocument(opts);
    }
    return _conn.find(db, coll, BsonWriter.encodeDocument(filter),
        opts: optsBson);
  }

  /// Streams the documents matching [filter], [batchSize] at a time. The
  /// native worker keeps the cursor open on this connection and fetches the
  /// next batch (one getMore) only when the consumer reads past the current
  /// one, so peak memory follows the batch and the first document arrives
  /// with the first batch, not after the last. [find] still materializes the
  /// whole result and stays the default; [findChunks] delivers the same
  /// batches as lists, one event per batch instead of per document.
  ///
  /// Drain or cancel the stream: while it is open, every other operation on
  /// this connection throws [StateError], also inside an `await for` over it
  /// and however few documents there are. Cancelling (or `break` in an
  /// `await for`) closes the server-side cursor. A paused, never-cancelled
  /// subscription holds the connection and the cursor.
  ///
  /// Once [limit] (when positive) documents have been delivered the server
  /// has already closed its cursor, so the stream ends without asking for
  /// another batch.
  Stream<BsonDocument> findStream(
    Map<String, Object?> filter, {
    int? limit,
    Map<String, Object?>? sort,
    Map<String, Object?>? projection,
    int batchSize = 1000,
  }) async* {
    var exhausted = await _conn.cursorOpen(
        db, coll, BsonWriter.encodeDocument(filter),
        opts: _cursorOpts(limit, sort, projection, batchSize),
        chunkDocs: batchSize);
    final cutAt = limit ?? 0; // 0 = no limit, negative = one batch
    var delivered = 0;
    var cut = false;
    try {
      while (true) {
        for (var d = _conn.pollOne(); d != null; d = _conn.pollOne()) {
          delivered++;
          yield d;
        }
        if (exhausted) break;
        if (cutAt > 0 && delivered >= cutAt) {
          cut = true;
          break;
        }
        exhausted = await _conn.cursorNext();
      }
    } finally {
      // Runs on completion, error, cancel and break alike.
      if (cut) {
        _conn.abandonCursor();
      } else {
        _conn.discardPending();
        if (_conn.hasOpenCursor) await _conn.cursorClose();
      }
    }
  }

  /// Streams the documents matching [filter] as lists of up to [batchSize]
  /// documents, one event per batch. Same cursor, ownership and closing rules
  /// as [findStream]; it never emits an empty list. Each list is new and
  /// stays valid after the next one arrives. After a last list shorter than
  /// [batchSize] the connection already takes other operations; do not count
  /// on it, since a full one still throws.
  ///
  /// Use it to process a large result in batches with peak memory bounded by
  /// the batch; prefer [find] for the whole list and [findStream] for the
  /// earliest first document.
  Stream<List<BsonDocument>> findChunks(
    Map<String, Object?> filter, {
    int? limit,
    Map<String, Object?>? sort,
    Map<String, Object?>? projection,
    int batchSize = 1000,
  }) async* {
    var exhausted = await _conn.cursorOpen(
        db, coll, BsonWriter.encodeDocument(filter),
        opts: _cursorOpts(limit, sort, projection, batchSize),
        chunkDocs: batchSize);
    final cutAt = limit ?? 0; // 0 = no limit, negative = one batch
    var delivered = 0;
    var cut = false;
    try {
      while (true) {
        final chunk = <BsonDocument>[];
        for (var d = _conn.pollOne(); d != null; d = _conn.pollOne()) {
          chunk.add(d);
        }
        if (chunk.isNotEmpty) {
          delivered += chunk.length;
          yield chunk;
        }
        if (exhausted) break;
        if (cutAt > 0 && delivered >= cutAt) {
          cut = true;
          break;
        }
        exhausted = await _conn.cursorNext();
      }
    } finally {
      if (cut) {
        _conn.abandonCursor();
      } else {
        _conn.discardPending();
        if (_conn.hasOpenCursor) await _conn.cursorClose();
      }
    }
  }

  // Cursor options shared by findStream and findChunks; the batch size is
  // always set so that one cursorNext costs at most one getMore.
  static Uint8List _cursorOpts(int? limit, Map<String, Object?>? sort,
      Map<String, Object?>? projection, int batchSize) {
    final opts = <String, Object?>{'batchSize': batchSize};
    if (limit != null) opts['limit'] = limit;
    if (sort != null) opts['sort'] = sort;
    if (projection != null) opts['projection'] = projection;
    return BsonWriter.encodeDocument(opts);
  }

  /// Finds the first document matching [filter], or null.
  Future<BsonDocument?> findOne(Map<String, Object?> filter,
      {Map<String, Object?>? sort}) async {
    final docs = await find(filter, limit: 1, sort: sort);
    return docs.isEmpty ? null : docs.first;
  }

  /// Updates one document matching [filter] with [update] (which must use
  /// operators, e.g. `{r'$set': {...}}`). Returns the reply.
  Future<BsonDocument> updateOne(
      Map<String, Object?> filter, Map<String, Object?> update) {
    return _conn.updateOne(db, coll, BsonWriter.encodeDocument(filter),
        BsonWriter.encodeDocument(update));
  }

  /// Deletes one document matching [filter]. Returns the reply.
  Future<BsonDocument> deleteOne(Map<String, Object?> filter) {
    return _conn.deleteOne(db, coll, BsonWriter.encodeDocument(filter));
  }

  /// Counts documents matching [filter] via the `count` command.
  Future<int> count([Map<String, Object?> filter = const {}]) async {
    final reply = await _conn.command(
        db,
        BsonWriter.encodeDocument({
          'count': coll,
          'query': filter,
        }));
    return reply.getInt('n') ?? 0;
  }

  /// Runs an aggregation [pipeline], returning the first cursor batch.
  /// (v1 does not iterate a server cursor beyond the first batch.)
  Future<List<BsonDocument>> aggregate(
      List<Map<String, Object?>> pipeline) async {
    final reply = await _conn.command(
        db,
        BsonWriter.encodeDocument({
          'aggregate': coll,
          'pipeline': pipeline,
          'cursor': <String, Object?>{},
        }));
    final cursor = reply.getDocument('cursor');
    final batch = cursor?.getList('firstBatch') ?? const [];
    return batch.whereType<BsonDocument>().toList();
  }

  /// Runs an arbitrary database [command] against this collection's db.
  Future<BsonDocument> command(Map<String, Object?> command) {
    return _conn.command(db, BsonWriter.encodeDocument(command));
  }
}
