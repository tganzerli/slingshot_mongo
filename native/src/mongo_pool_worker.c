/// mongo_pool_worker.c — Body of the per-conn worker thread for the MongoDB
/// pool. One worker owns one `mongoc_client_t` for the entire pool lifetime
/// and is the ONLY thread that touches it (libmongoc clients are not
/// thread-safe).
///
/// libmongoc operations are blocking; the thread-per-conn design keeps the
/// Dart event loop free because the blocking call runs on this OS thread,
/// not the isolate. The vertical contract matches the relational drivers:
/// snapshot the slot, run the op, clear the slot, post an int64 to the
/// Native Port. What differs is the op dispatch (typed union, not a SQL
/// string) and the result shape (a chain of copied BSON buffers).

#include "mongo_pool.h"
#include "mongo_pool_internal.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <mongoc/mongoc.h>

#include "dart/dart_api_dl.h"

#define WORKER_PORT_OK      ((int64_t)1)
#define WORKER_PORT_ABORTED ((int64_t)2)
#define WORKER_PORT_OK_EXHAUSTED ((int64_t)3)  // ABI 1.2: chunk delivered AND cursor done

// Records a libmongoc failure into the conn so Dart can surface the real
// message + code (native_mongo_last_error / _code) instead of an opaque
// "aborted".
static void set_error(mongo_conn_t* conn, const bson_error_t* err) {
    if (err != NULL) {
        snprintf(conn->last_error, MONGO_ERR_BUF, "%s", err->message);
        conn->last_error_code = (int32_t)err->code;
    } else {
        snprintf(conn->last_error, MONGO_ERR_BUF, "unknown error");
        conn->last_error_code = 0;
    }
}

// Allocates a result wrapper owning a copy of `len` BSON bytes. NULL on OOM.
static native_mongo_result_t* make_result(const uint8_t* data, int32_t len) {
    native_mongo_result_t* w =
        (native_mongo_result_t*)calloc(1, sizeof(*w));
    if (w == NULL) return NULL;
    w->data = (uint8_t*)malloc((size_t)len);
    if (w->data == NULL) { free(w); return NULL; }
    memcpy(w->data, data, (size_t)len);
    w->len = len;
    w->next = NULL;
    return w;
}

// Frees a chain of result wrappers (buffer + node).
static void free_result_chain(native_mongo_result_t* head) {
    while (head != NULL) {
        native_mongo_result_t* next = head->next;
        free(head->data);
        free(head);
        head = next;
    }
}

// Stores a single reply document (from a write/command) as a chain of one.
static int64_t store_single(mongo_conn_t* conn, const bson_t* reply) {
    native_mongo_result_t* w =
        make_result(bson_get_data(reply), (int32_t)reply->len);
    if (w == NULL) return WORKER_PORT_ABORTED;
    conn->last_result = w;
    return WORKER_PORT_OK;
}

// ── find: drain the cursor into a chain of copied documents ──
static int64_t execute_find(mongo_conn_t* conn) {
    mongoc_collection_t* coll =
        mongoc_client_get_collection(conn->client, conn->db, conn->coll);
    bson_t filter, opts;
    bson_init_static(&filter, conn->doc1, (size_t)conn->doc1_len);
    int has_opts = (conn->doc2 != NULL && conn->doc2_len > 0);
    if (has_opts) bson_init_static(&opts, conn->doc2, (size_t)conn->doc2_len);

    mongoc_cursor_t* cur = mongoc_collection_find_with_opts(
        coll, &filter, has_opts ? &opts : NULL, NULL);

    native_mongo_result_t* head = NULL;
    native_mongo_result_t* tail = NULL;
    const bson_t* doc;
    int64_t status = WORKER_PORT_OK;
    while (mongoc_cursor_next(cur, &doc)) {
        native_mongo_result_t* w =
            make_result(bson_get_data(doc), (int32_t)doc->len);
        if (w == NULL) { free_result_chain(head); head = NULL;
                         status = WORKER_PORT_ABORTED; goto done; }
        if (head == NULL) head = tail = w;
        else { tail->next = w; tail = w; }
    }
    bson_error_t err;
    if (mongoc_cursor_error(cur, &err)) {
        set_error(conn, &err);
        free_result_chain(head);
        head = NULL;
        status = WORKER_PORT_ABORTED;
    }
done:
    conn->last_result = head;  // NULL for a 0-document find (still OK)
    mongoc_cursor_destroy(cur);
    mongoc_collection_destroy(coll);
    return status;
}

// ── insert_one / update_one / delete_one : one reply document ──
static int64_t execute_write(mongo_conn_t* conn) {
    mongoc_collection_t* coll =
        mongoc_client_get_collection(conn->client, conn->db, conn->coll);
    bson_t d1;
    bson_init_static(&d1, conn->doc1, (size_t)conn->doc1_len);
    bson_t reply;
    bson_error_t err;
    bool ok = false;

    if (conn->op == MONGO_OP_INSERT_ONE) {
        ok = mongoc_collection_insert_one(coll, &d1, NULL, &reply, &err);
    } else if (conn->op == MONGO_OP_UPDATE_ONE) {
        bson_t d2;
        bson_init_static(&d2, conn->doc2, (size_t)conn->doc2_len);
        ok = mongoc_collection_update_one(coll, &d1, &d2, NULL, &reply, &err);
    } else { // MONGO_OP_DELETE_ONE
        ok = mongoc_collection_delete_one(coll, &d1, NULL, &reply, &err);
    }

    int64_t status;
    if (!ok) {
        set_error(conn, &err);
        status = WORKER_PORT_ABORTED;
    } else {
        status = store_single(conn, &reply);
    }
    bson_destroy(&reply);
    mongoc_collection_destroy(coll);
    return status;
}

// ── command : one reply document ──
static int64_t execute_command(mongo_conn_t* conn) {
    bson_t cmd;
    bson_init_static(&cmd, conn->doc1, (size_t)conn->doc1_len);
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_client_command_simple(
        conn->client, conn->db, &cmd, NULL, &reply, &err);
    int64_t status;
    if (!ok) {
        set_error(conn, &err);
        status = WORKER_PORT_ABORTED;
    } else {
        status = store_single(conn, &reply);
    }
    bson_destroy(&reply);
    return status;
}

// ── insert_many : slice the contiguous blob, one bulk insert, one reply ──
static int64_t execute_insert_many(mongo_conn_t* conn) {
    mongoc_collection_t* coll =
        mongoc_client_get_collection(conn->client, conn->db, conn->coll);
    int32_t n = conn->doc_count;

    bson_t*       docs = (bson_t*)malloc(sizeof(bson_t) * (size_t)n);
    const bson_t** ptrs = (const bson_t**)malloc(sizeof(bson_t*) * (size_t)n);
    if (docs == NULL || ptrs == NULL) {
        free(docs); free(ptrs);
        mongoc_collection_destroy(coll);
        set_error(conn, NULL);
        return WORKER_PORT_ABORTED;
    }

    // The N documents are concatenated back-to-back in conn->doc1; each is
    // self-delimiting via its int32 little-endian length prefix. Slice them
    // with bson_init_static (zero-copy over the slot's single copy).
    int32_t off = 0;
    int valid = 1;
    for (int32_t i = 0; i < n; i++) {
        if (off + 4 > conn->doc1_len) { valid = 0; break; }
        int32_t len;
        memcpy(&len, conn->doc1 + off, sizeof(int32_t));  // BSON prefix is LE
        if (len < 5 || off + len > conn->doc1_len) { valid = 0; break; }
        if (!bson_init_static(&docs[i], conn->doc1 + off, (size_t)len)) {
            valid = 0; break;
        }
        ptrs[i] = &docs[i];
        off += len;
    }
    if (!valid || off != conn->doc1_len) {
        snprintf(conn->last_error, MONGO_ERR_BUF,
                 "insert_many: malformed BSON blob (doc_count/length mismatch)");
        conn->last_error_code = 0;
        free(docs); free(ptrs);
        mongoc_collection_destroy(coll);
        return WORKER_PORT_ABORTED;
    }

    bson_t opts;
    bson_init(&opts);
    BSON_APPEND_BOOL(&opts, "ordered", conn->bulk_ordered != 0);

    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_insert_many(
        coll, ptrs, (size_t)n, &opts, &reply, &err);

    int64_t status = WORKER_PORT_OK;
    if (!ok) {
        set_error(conn, &err);
        status = WORKER_PORT_ABORTED;
    }
    // Store the reply ALWAYS (insertedCount, and writeErrors[] on partial
    // failure) so Dart surfaces per-index errors even on an aborted op.
    if (store_single(conn, &reply) == WORKER_PORT_ABORTED) {
        status = WORKER_PORT_ABORTED;  // OOM copying the reply
    }

    bson_destroy(&opts);
    bson_destroy(&reply);
    free(docs);
    free(ptrs);
    mongoc_collection_destroy(coll);
    return status;
}

// ── Live cursor (ABI 1.2) ──
//
// One per conn, outside the slot payload, touched only on this thread. The
// chunk boundary is built by counting because libmongoc has no batch-boundary
// API: with batchSize = chunk, `chunk` next() calls fetch nothing and the
// (chunk+1)-th triggers exactly one getMore (spike S1, on 2.3.3 and 1.30.4).
// Neither more() nor get_id() == 0 is trusted to mean "done" (S2): when the
// 16 MB cap cuts a server batch (S5) batch and chunk boundaries drift apart,
// and the id can be 0 with documents still buffered. Only a short chunk says
// the cursor is exhausted.

static void destroy_cursor(mongo_conn_t* conn) {
    // destroy kills the server-side cursor when it is still live (spike S3).
    if (conn->cursor != NULL) { mongoc_cursor_destroy(conn->cursor); conn->cursor = NULL; }
    if (conn->cursor_coll != NULL) { mongoc_collection_destroy(conn->cursor_coll); conn->cursor_coll = NULL; }
}

// Copies up to cursor_chunk docs into last_result, and never calls next()
// past the chunk: the (chunk+1)-th call is what would fetch the next batch.
static int64_t fill_chunk(mongo_conn_t* conn) {
    // Dart drains or discards a chunk before asking for the next one. A chain
    // still here is a contract slip; free it rather than leak it.
    free_result_chain(conn->last_result);
    conn->last_result = NULL;

    native_mongo_result_t* head = NULL;
    native_mongo_result_t* tail = NULL;
    const bson_t* doc;
    int32_t got = 0;
    while (got < conn->cursor_chunk && mongoc_cursor_next(conn->cursor, &doc)) {
        native_mongo_result_t* w =
            make_result(bson_get_data(doc), (int32_t)doc->len);
        if (w == NULL) {
            free_result_chain(head);
            set_error(conn, NULL);
            destroy_cursor(conn);
            return WORKER_PORT_ABORTED;
        }
        if (head == NULL) head = tail = w;
        else { tail->next = w; tail = w; }
        got++;
    }
    if (got < conn->cursor_chunk) {  // next() returned false: error or end
        bson_error_t err;
        if (mongoc_cursor_error(conn->cursor, &err)) {
            set_error(conn, &err);
            free_result_chain(head);
            destroy_cursor(conn);
            return WORKER_PORT_ABORTED;
        }
        conn->last_result = head;
        destroy_cursor(conn);
        return WORKER_PORT_OK_EXHAUSTED;
    }
    conn->last_result = head;
    return WORKER_PORT_OK;
}

static int64_t execute_cursor_open(mongo_conn_t* conn) {
    destroy_cursor(conn);  // one cursor per conn; the dispatch already did this
    conn->cursor_coll =
        mongoc_client_get_collection(conn->client, conn->db, conn->coll);
    bson_t filter, opts;
    bson_init_static(&filter, conn->doc1, (size_t)conn->doc1_len);
    int has_opts = (conn->doc2 != NULL && conn->doc2_len > 0);
    if (has_opts) bson_init_static(&opts, conn->doc2, (size_t)conn->doc2_len);
    conn->cursor = mongoc_collection_find_with_opts(
        conn->cursor_coll, &filter, has_opts ? &opts : NULL, NULL);
    // doc_count carries chunk_docs and is zeroed with the slot after this op.
    conn->cursor_chunk = conn->doc_count;
    return fill_chunk(conn);
}

static int64_t execute_cursor_next(mongo_conn_t* conn) {
    if (conn->cursor == NULL) {
        snprintf(conn->last_error, MONGO_ERR_BUF,
                 "cursor_next: no open cursor on this connection");
        conn->last_error_code = 0;
        return WORKER_PORT_ABORTED;
    }
    return fill_chunk(conn);
}

static inline uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static inline void cpu_relax(void) {
#if defined(__aarch64__) || defined(__arm64__)
    __asm__ __volatile__("yield");
#elif defined(__x86_64__) || defined(__i386__)
    __asm__ __volatile__("pause");
#endif
}

// Bounded spin: after posting, stay awake for up to MONGO_SPIN_NS watching
// `pending`, so an op submitted right after the reply skips the condvar wake.
// At most pool->spin_cap workers spin at once; the rest go straight to the
// condvar. The condvar path is unchanged: this only delays the sleep.
#ifdef MONGO_SPIN_STATS
#define SPIN_STAT(stmt) do { stmt; } while (0)
#else
#define SPIN_STAT(stmt) do { } while (0)
#endif

static void spin_for_next_op(mongo_conn_t* conn) {
    mongo_pool_t* pool = conn->pool;
    if (MONGO_SPIN_NS <= 0 || pool->spin_cap <= 0) return;
    SPIN_STAT(conn->spin_calls++);
    // Miss cut: this conn missed MONGO_SPIN_MISS_LIMIT times in a row.
    if (conn->spin_backoff_left > 0) {
        conn->spin_backoff_left--;
        SPIN_STAT(conn->spin_backoff++);
        return;
    }
    // Cheap pre-check: above the cap, skip the RMW pair on the shared counter.
    if (atomic_load_explicit(&pool->spinners, memory_order_relaxed) >= pool->spin_cap) {
        SPIN_STAT(conn->spin_skipped++);
        return;
    }
    if (atomic_fetch_add(&pool->spinners, 1) < pool->spin_cap) {
        uint64_t t0 = now_ns();
        uint64_t until = t0 + (uint64_t)MONGO_SPIN_NS;
        while (!atomic_load_explicit(&conn->pending, memory_order_acquire) &&
               !atomic_load(&conn->shutdown_requested) && now_ns() < until) {
            cpu_relax();
        }
        int hit = atomic_load_explicit(&conn->pending, memory_order_acquire);
        if (hit) {
            conn->spin_miss_streak = 0;
        } else if (++conn->spin_miss_streak >= MONGO_SPIN_MISS_LIMIT) {
            conn->spin_miss_streak = 0;
            conn->spin_backoff_left = MONGO_SPIN_RESUME;
        }
        SPIN_STAT({
            conn->spin_ns += now_ns() - t0;
            if (hit) conn->spin_hits++;
            else conn->spin_misses++;
        });
    } else {
        SPIN_STAT(conn->spin_skipped++);
    }
    atomic_fetch_sub(&pool->spinners, 1);
}

#ifdef MONGO_WAKE_STATS
static void wake_record(mongo_conn_t* conn, uint64_t ns) {
    conn->wake_n++;
    conn->wake_ns += ns;
    if (ns > conn->wake_max_ns) conn->wake_max_ns = ns;
    uint64_t us = ns / 1000u;
    int b = 0;
    while (us > 0 && b < MONGO_WAKE_BUCKETS - 1) { us >>= 1; b++; }
    conn->wake_hist[b]++;
}
#endif

void* mongo_pool_worker_main(void* arg) {
    mongo_conn_t* conn = (mongo_conn_t*)arg;

    while (1) {
        // ── 1. Wait for work or shutdown ──
        pthread_mutex_lock(&conn->slot_mutex);
#ifdef MONGO_WAKE_STATS
        int waited = 0;
#endif
        while (!conn->slot_filled &&
               !atomic_load(&conn->shutdown_requested)) {
            pthread_cond_wait(&conn->slot_cond, &conn->slot_mutex);
            WAKE_STAT(waited = 1);
        }
        // Only a sleep that ended with an op counts: a slot already filled
        // (spin hit, or the op landed before the worker slept) never waited,
        // and a shutdown wake carries no signal timestamp.
        WAKE_STAT(if (waited && conn->slot_filled) {
            wake_record(conn, wake_now_ns() - conn->wake_t_signal);
        });
        if (!conn->slot_filled &&
            atomic_load(&conn->shutdown_requested)) {
            pthread_mutex_unlock(&conn->slot_mutex);
            // The cursor rides on this client: release it on this thread,
            // before teardown_conn pushes the client back.
            destroy_cursor(conn);
            break;
        }
        int op = conn->op;
        int64_t port_id = conn->port_id;
        atomic_store_explicit(&conn->pending, 0, memory_order_relaxed);
        pthread_mutex_unlock(&conn->slot_mutex);

        // ── 2. Reset error, execute (blocking) ──
        conn->last_error[0] = '\0';
        conn->last_error_code = 0;
        int64_t status;
        // Lazy close: any op other than NEXT ends a live cursor first. Dart
        // forbids interleaving ops with an open stream, so this only fires
        // after a release without close, and here it runs on the right thread.
        if (conn->cursor != NULL && op != MONGO_OP_CURSOR_NEXT) destroy_cursor(conn);
        // Every op needs an explicit case: the default still means a write.
        switch (op) {
            case MONGO_OP_FIND:         status = execute_find(conn); break;
            case MONGO_OP_COMMAND:      status = execute_command(conn); break;
            case MONGO_OP_INSERT_MANY:  status = execute_insert_many(conn); break;
            case MONGO_OP_CURSOR_OPEN:  status = execute_cursor_open(conn); break;
            case MONGO_OP_CURSOR_NEXT:  status = execute_cursor_next(conn); break;
            case MONGO_OP_CURSOR_CLOSE: status = WORKER_PORT_OK; break;  // closed above
            default:                    status = execute_write(conn); break;
        }

        // ── 3. Clear slot FIRST (before signalling, so no race on the slot) ──
        pthread_mutex_lock(&conn->slot_mutex);
        mongo_pool_free_slot_payload(conn);
        conn->slot_filled = 0;
        pthread_cond_signal(&conn->slot_cond);
        pthread_mutex_unlock(&conn->slot_mutex);

        // ── 4. Notify Dart ──
        Dart_CObject msg;
        msg.type = Dart_CObject_kInt64;
        msg.value.as_int64 = status;
        Dart_PostCObject_DL((Dart_Port)port_id, &msg);

        // ── 5. Bounded spin before going back to the condvar ──
        spin_for_next_op(conn);
    }

    return NULL;
}
