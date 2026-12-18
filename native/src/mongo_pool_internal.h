/// mongo_pool_internal.h — Private layout of `mongo_pool_t` /
/// `mongo_conn_t` / `native_mongo_result_t`, shared between
/// `mongo_pool.c`, `mongo_pool_worker.c` and `native_mongo.c`. NOT exposed
/// via the public ABI; nothing outside `native/src/` should include it.

#ifndef MONGO_POOL_INTERNAL_H
#define MONGO_POOL_INTERNAL_H

#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <mongoc/mongoc.h>

#include "mongo_pool.h"
#include "native_mongo.h"   // for the native_mongo_result_t typedef

#ifdef MONGO_WAKE_STATS
#include <time.h>
#define MONGO_WAKE_BUCKETS 16
#define WAKE_STAT(stmt) do { stmt; } while (0)
static inline uint64_t wake_now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}
#else
#define WAKE_STAT(stmt) do { } while (0)
#endif

/// Operation kinds carried in a slot. There is no universal query string in
/// MongoDB, so the operation IS the type (the vertical contract carries a
/// discriminated union instead of a SQL string).
enum mongo_op {
    MONGO_OP_FIND         = 1,
    MONGO_OP_INSERT_ONE   = 2,
    MONGO_OP_UPDATE_ONE   = 3,
    MONGO_OP_DELETE_ONE   = 4,
    MONGO_OP_COMMAND      = 5,
    MONGO_OP_INSERT_MANY  = 6,  // ABI MINOR 1.1: bulk insert (F1-Mongo)
    MONGO_OP_CURSOR_OPEN  = 7,  // ABI MINOR 1.2: find kept open, first chunk delivered
    MONGO_OP_CURSOR_NEXT  = 8,  // ABI MINOR 1.2: next chunk (one getMore at most)
    MONGO_OP_CURSOR_CLOSE = 9   // ABI MINOR 1.2: destroy the open cursor, if any
};

#define MONGO_ERR_BUF 512

/// Result wrapper. Owns a COPY of one returned BSON document buffer, because
/// the cursor / reply buffer libmongoc hands back is only valid until the
/// next `mongoc_cursor_next` / `bson_destroy`. Results are chained so
/// `native_mongo_poll_result` can return each document of a `find` in order.
struct native_mongo_result {
    uint8_t* data;                       // owned copy of the BSON document
    int32_t  len;                        // byte length (== document length prefix)
    struct native_mongo_result* next;    // NULL for the last / a single reply
};

/// Per-connection state. Owns one `mongoc_client_t` (popped from the shared
/// client pool and held for the pool's lifetime) and one worker thread that
/// is the ONLY thread to touch that client (libmongoc clients are not
/// thread-safe).
struct mongo_conn {
    mongoc_client_t* client;       // popped from pool->client_pool (owned until push)
    struct mongo_pool* pool;       // back-pointer
    int32_t index;                 // position in pool->conns[]

    // ── Free-list state (protected by pool->mutex) ──
    int32_t in_use;                // 0 = free, 1 = checked out

    // ── Worker mailbox (protected by slot_mutex) ──
    pthread_t worker;
    pthread_mutex_t slot_mutex;
    pthread_cond_t  slot_cond;

    // ── Slot payload — valid iff slot_filled == 1 ──
    int slot_filled;
    int op;                        // enum mongo_op
    char* db;                      // owned copies
    char* coll;                    // NULL for MONGO_OP_COMMAND
    uint8_t* doc1;                 // owned copy: filter / document / selector / command
    int32_t  doc1_len;
    uint8_t* doc2;                 // owned copy: opts / update (NULL when unused)
    int32_t  doc2_len;
    int32_t  doc_count;            // MONGO_OP_INSERT_MANY: number of docs in doc1 blob
    int32_t  bulk_ordered;         // MONGO_OP_INSERT_MANY: 1 = ordered, 0 = unordered
    int64_t port_id;
    int64_t timeout_ms;

    // ── Result hand-off — set by worker before posting, drained by
    //    native_mongo_poll_result. Ownership passes to the caller. ──
    native_mongo_result_t* last_result;

    // ── Live cursor (ABI 1.2) — OUTSIDE the slot payload, which is zeroed after
    //    every op. Survives across ops; at most one per conn. Touched ONLY by
    //    the worker thread, and by teardown_conn after the worker is joined:
    //    the client it rides on is not thread-safe. ──
    mongoc_cursor_t*     cursor;        // NULL = no open cursor
    mongoc_collection_t* cursor_coll;   // kept alive while the cursor lives
    int32_t              cursor_chunk;  // docs delivered per open / next

    // ── Error hand-off — filled by the worker on an aborted op, read via
    //    native_mongo_last_error / _code. ──
    char    last_error[MONGO_ERR_BUF];
    int32_t last_error_code;

    // ── Shutdown flag (atomic; read in worker loop) ──
    _Atomic int shutdown_requested;

    // ── Bounded spin: the worker polls briefly after posting ──
    // Set to 1 by submit_op / submit_ctl under slot_mutex, before the signal;
    // cleared by the worker when it takes the op. The worker polls it for a
    // short window after posting, so a back-to-back op skips the condvar wake.
    _Atomic int pending;

    // Miss cut. Written and read only by this conn's worker: after
    // MONGO_SPIN_MISS_LIMIT misses in a row the worker skips the spin for the
    // next MONGO_SPIN_RESUME ops; a hit resets the streak.
    int32_t spin_miss_streak;
    int32_t spin_backoff_left;

#ifdef MONGO_SPIN_STATS
    // Spin counters. Written only
    // by this conn's worker; read by mongo_pool_destroy after the join, which
    // orders the writes, so plain integers suffice.
    uint64_t spin_calls;     // spin_for_next_op entered with the spin enabled
    uint64_t spin_skipped;   // pool at the cap: went straight to the condvar
    uint64_t spin_hits;      // next op present when the spin ended (it may have
                             // landed just after the window ran out: no sleep either way)
    uint64_t spin_misses;    // no op when the spin ended (window out, or shutdown)
    uint64_t spin_ns;        // time spent in the loop
    uint64_t spin_backoff;   // skipped by the miss cut (calls = skipped + backoff + hits + misses)
#endif

#ifdef MONGO_WAKE_STATS
    // Condvar wake latency: from the
    // submit's pthread_cond_signal to the worker's pthread_cond_wait returning,
    // counted only when the worker actually slept. wake_t_signal is written by
    // the submitter under slot_mutex and read by the worker after reacquiring
    // it; the rest is written only by the worker and read after the join.
    uint64_t wake_t_signal;
    uint64_t wake_n;
    uint64_t wake_ns;
    uint64_t wake_max_ns;
    uint64_t wake_hist[MONGO_WAKE_BUCKETS];  // bucket b: [2^(b-1), 2^b) us; b=0 is < 1 us;
                                             // the last bucket is open (>= 2^(B-2) us)
#endif
};

/// Pool state. Owns the shared libmongoc client pool, the URI, the conn
/// array, and the free-list mutex/condvar.
struct mongo_pool {
    mongoc_client_pool_t* client_pool;   // owned
    mongoc_uri_t* uri;                   // owned

    int32_t max_size;
    int64_t default_acquire_timeout_ms;

    struct mongo_conn* conns;            // contiguous array, length = max_size
    pthread_mutex_t mutex;               // protects in_use scans
    pthread_cond_t  free_cond;           // signaled by release

    _Atomic int shutting_down;           // 1 = mongo_pool_destroy in progress

    // Workers currently in the bounded spin, and the cap on them. The cap keeps
    // 16 or 64 workers from burning the 2-4 CPUs of a container.
    _Atomic int spinners;
    int32_t spin_cap;

    // Index of the conn released last, or -1 (protected by `mutex`). With the
    // spin on, acquire tries it first: its worker just posted and is the one in
    // the spin window.
    int32_t last_released;
};

/// Bounded spin after the post. Off by default: the cap is per pool, so with
/// several pools in one process up to one worker per pool spins at once,
/// which can cost throughput when the pools compete for CPU. Opt in with
/// `-DMONGO_SPIN_CAP=1`.
#ifndef MONGO_SPIN_NS
#define MONGO_SPIN_NS 30000
#endif
#ifndef MONGO_SPIN_CAP
#define MONGO_SPIN_CAP 0
#endif
/// Miss cut of the spin: K misses in a row
/// turn a conn's spin off for R ops. Fixed before measuring.
#ifndef MONGO_SPIN_MISS_LIMIT
#define MONGO_SPIN_MISS_LIMIT 8
#endif
#ifndef MONGO_SPIN_RESUME
#define MONGO_SPIN_RESUME 64
#endif

/// Worker thread entry point. Defined in `mongo_pool_worker.c`. `arg` is the
/// `mongo_conn_t*` whose `client` field this worker services.
void* mongo_pool_worker_main(void* arg);

/// Frees the slot payload (db/coll strings + BSON buffers) and resets the
/// scalar fields. Caller MUST hold `conn->slot_mutex` OR be the teardown
/// path where the worker is already joined. Safe on an already-empty slot.
void mongo_pool_free_slot_payload(mongo_conn_t* conn);

#endif /* MONGO_POOL_INTERNAL_H */
