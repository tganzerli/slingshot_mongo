/// mongo_pool.h — Native thread/conn pool for MongoDB (thread-per-conn
/// over libmongoc's connection pool).
///
/// Same layout as the relational pools of the family. The vertical
/// contract is IDENTICAL to the relational drivers (submit → the worker
/// blocks → posts an int64 to a Native Port → caller polls the result), but
/// the internal core differs: the vertical contract is constant, and the
/// native core is free per driver.
///
/// Pool model (chosen by a spike before the driver was built):
/// a single `mongoc_client_pool_t` is built from the connection URI; each
/// of the N worker threads owns one `mongoc_client_t` popped once at
/// startup and pushed back at teardown (pop-hold-push). This gives
/// thread-per-conn semantics AND correct background SDAM monitoring —
/// `mongoc_client_t` is NOT thread-safe, so 1 client per thread is the
/// idiomatic use.
///
/// Two differences from the relational pools, forced by the document model:
///   * Connection coordinates are a MongoDB URI string (not discrete
///     host/user/pass/port).
///   * There is no universal query string; submissions are TYPED per
///     operation. Each carries the target db + collection and one or two
///     BSON buffers (the caller-encoded documents), plus a Native Port.
///
/// This public header exposes ONLY opaque handles and primitive types — it
/// does not include <mongoc/mongoc.h>. Both handles are opaque to Dart
/// (`Pointer<Void>`).

#ifndef MONGO_POOL_H
#define MONGO_POOL_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/// Opaque pool handle. Internal layout in `mongo_pool_internal.h`.
typedef struct mongo_pool mongo_pool_t;

/// Opaque per-connection handle. Each instance owns exactly one
/// `mongoc_client_t` (popped from the shared client pool) and one worker
/// pthread, bound for the entire pool lifetime.
typedef struct mongo_conn mongo_conn_t;

/// Creates a pool of `max_size` connections from a MongoDB `uri`
/// (e.g. "mongodb://user:pass@host:27017/?authSource=admin").
///
/// Builds one `mongoc_client_pool_t` (maxPoolSize forced to at least
/// `max_size`), pops `max_size` clients (one per worker), and spawns one
/// worker pthread per conn. Returns NULL on a bad URI, a failed pop, or a
/// failed thread spawn (partial state rolled back). Failures printed to
/// stderr, consistent with the other pools.
///
/// `min_size` is reserved for a future warm-up policy; the pool currently
/// always allocates `max_size`. `max_size` must be ≥ 1.
/// `acquire_timeout_ms` is the default deadline for `mongo_pool_acquire`
/// callers passing 0.
mongo_pool_t* mongo_pool_create(
    const char* uri,
    int32_t min_size,
    int32_t max_size,
    int64_t acquire_timeout_ms
);

/// Blocks until a free `mongo_conn_t*` is available or `timeout_ms`
/// elapses. Same semantics as the relational pools:
///   * `0`  → pool default; if that is also 0, non-blocking probe.
///   * `>0` → wait up to that many milliseconds.
///   * `<0` → wait indefinitely.
/// Returns NULL on timeout. Must be returned via `mongo_pool_release`.
mongo_conn_t* mongo_pool_acquire(mongo_pool_t* pool, int64_t timeout_ms);

/// Returns a `mongo_conn_t*` to the pool. No-op if `conn` is NULL.
void mongo_pool_release(mongo_pool_t* pool, mongo_conn_t* conn);

/* ─────── Typed operation submissions ───────
 *
 * All are non-blocking dispatch. The worker wakes up, runs the operation
 * with libmongoc (blocking), and posts to `port_id`:
 *   * int64 = 1 → success; drain via `native_mongo_poll_result`.
 *   * int64 = 2 → aborted; the error text/code is available via
 *                 `native_mongo_last_error` / `_code` (native_mongo.h).
 *   * int64 = 3 → success AND the cursor is exhausted (cursor ops only,
 *                 ABI 1.2); drain the final chunk, no close needed.
 * Each returns 1 on dispatch success, 0 if the slot is busy, the conn is
 * shut down, or allocation failed.
 *
 * BSON buffers (`*_bson` + `*_len`) are caller-encoded documents; they are
 * copied into the slot on dispatch, so the caller may free them on return.
 * `db` and `coll` are copied too.
 */

/// Runs `find` with `filter` and optional `opts` (limit/sort/projection…,
/// or NULL/0). Yields the matched documents, chained (drain N times).
int mongo_pool_submit_find(
    mongo_conn_t* conn,
    const char* db, const char* coll,
    const uint8_t* filter_bson, int32_t filter_len,
    const uint8_t* opts_bson, int32_t opts_len,
    int64_t port_id, int64_t timeout_ms
);

/// Inserts one `document`. Yields the write reply (insertedCount, …).
int mongo_pool_submit_insert_one(
    mongo_conn_t* conn,
    const char* db, const char* coll,
    const uint8_t* doc_bson, int32_t doc_len,
    int64_t port_id, int64_t timeout_ms
);

/// Updates one document matching `selector` with `update` (must use
/// operators, e.g. `$set`). Yields the reply (matchedCount/modifiedCount).
int mongo_pool_submit_update_one(
    mongo_conn_t* conn,
    const char* db, const char* coll,
    const uint8_t* selector_bson, int32_t selector_len,
    const uint8_t* update_bson, int32_t update_len,
    int64_t port_id, int64_t timeout_ms
);

/// Deletes one document matching `selector`. Yields the reply (deletedCount).
int mongo_pool_submit_delete_one(
    mongo_conn_t* conn,
    const char* db, const char* coll,
    const uint8_t* selector_bson, int32_t selector_len,
    int64_t port_id, int64_t timeout_ms
);

/// Runs an arbitrary database `command` (count, createIndexes, aggregate
/// with an inline cursor batch, ping…). Yields the single reply document.
int mongo_pool_submit_command(
    mongo_conn_t* conn,
    const char* db,
    const uint8_t* command_bson, int32_t command_len,
    int64_t port_id, int64_t timeout_ms
);

/// Inserts N documents in one operation (F1-Mongo bulk, ABI MINOR 1.1) via
/// mongoc_collection_insert_many. `docs_bson` is `doc_count` BSON documents
/// concatenated back-to-back; each is self-delimiting (its int32 length
/// prefix), so the worker slices them with bson_init_static. `docs_total_len`
/// is the byte length of the whole blob. `ordered` != 0 preserves order and
/// stops at the first write error; 0 = unordered (faster, collects all write
/// errors). libmongoc auto-splits by maxWriteBatchSize / maxMessageSizeBytes.
///
/// Yields ONE reply document (insertedCount, and writeErrors[] on partial
/// failure). Unlike the single-doc writes, the reply is stored EVEN when the
/// op reports failure, so the caller can surface per-index write errors; the
/// real bson_error_t is also available via native_mongo_last_error / _code.
int mongo_pool_submit_insert_many(
    mongo_conn_t* conn,
    const char* db, const char* coll,
    const uint8_t* docs_bson, int32_t docs_total_len,
    int32_t doc_count, int32_t ordered,
    int64_t port_id, int64_t timeout_ms
);

/* ─────── Live cursor (ABI MINOR 1.2) ───────
 *
 * At most one cursor per conn. It survives across ops and is touched only by
 * the conn's worker thread. Any op other than cursor_next closes a live
 * cursor before running, so a cursor abandoned by a release is still freed
 * on the right thread. Drain or discard each chunk via native_mongo_poll_result
 * before the next submit.
 */

/// Opens a find cursor and delivers its first chunk of up to `chunk_docs`
/// documents (drain via native_mongo_poll_result until NULL = end of chunk).
/// `opts` should carry batchSize == chunk_docs, so that one cursor_next costs
/// at most one getMore. Port code 3 means the cursor was exhausted within this
/// chunk and is already destroyed. Returns 0 (not dispatched) if
/// `chunk_docs` <= 0 or `coll` is NULL.
int mongo_pool_submit_cursor_open(
    mongo_conn_t* conn,
    const char* db, const char* coll,
    const uint8_t* filter_bson, int32_t filter_len,
    const uint8_t* opts_bson, int32_t opts_len,
    int32_t chunk_docs,
    int64_t port_id, int64_t timeout_ms
);

/// Delivers the next chunk of the open cursor. A short chunk ends the cursor
/// and posts code 3. Aborted (2) if no cursor is open or the server fails it
/// (for example CursorNotFound, code 43), and the cursor is then destroyed.
int mongo_pool_submit_cursor_next(mongo_conn_t* conn, int64_t port_id, int64_t timeout_ms);

/// Destroys the open cursor, if any; libmongoc kills the server-side cursor
/// when it is still live. Idempotent: posts 1 with or without a cursor.
int mongo_pool_submit_cursor_close(mongo_conn_t* conn, int64_t port_id, int64_t timeout_ms);

/// Tears the pool down. Signals shutdown to every worker, joins all
/// threads, pushes every client back and destroys the client pool, frees
/// the pool struct. After this returns, `pool` and every derived
/// `mongo_conn_t*` are dangling. No-op on NULL.
void mongo_pool_destroy(mongo_pool_t* pool);

#ifdef __cplusplus
}
#endif

#endif /* MONGO_POOL_H */
