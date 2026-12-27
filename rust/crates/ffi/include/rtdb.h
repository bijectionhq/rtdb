/* librtdb, C ABI v8.
 *
 * The library runs RTDB in this process. `rtdb_abi_v8` is its only symbol. The
 * messages that the slots take and give are protobuf, in rtdb.proto beside this
 * file and the files that it imports. No slot takes or gives JSON. Rows are Arrow C data, always in the order
 * (array, schema). It opens no port and knows no users: the process owns its
 * databases.
 *
 * There are two kinds of database. `database_open` opens one that is durable in
 * a private directory. It takes typed writes and queries: the slots `write_*`,
 * `commit_settle`, `database_query` and `database_drive`.
 * `database_open_ephemeral` opens one that lives in memory and answers SQL: the
 * slots `session_*`, `operation_new` and `statement_*`. A slot of the other kind
 * is refused as `wrong_handle`.
 *
 * STATUS. Every slot returns one of four numbers.
 *
 *   0  done     The effect holds, as durably as the slot promises.
 *   1  refused  Nothing changed. Bad input, a wrong handle, a guard, a conflict,
 *               a limit or a cancelled call.
 *   2  unknown  The effect may have happened. Settle it, and never send the same
 *               work under another key.
 *   3  failed   This call changed nothing, and the request is not the cause.
 *
 * SETTLING. After a 2 or a caught panic the database has stopped. Every handle
 * that comes from it returns 3 with the code `session_stopped`, and only `close`
 * and `release` still work. Error handles stay readable. To learn what happened
 * to a write of a directory:
 *
 *   1. close the database.
 *   2. database_open the same directory again.
 *   3. write_open with the same retry key and guards, and give it the same
 *      changes and rows in the same order.
 *   4. commit_settle. It decides nothing. The receipt says
 *        APPLIED        the write is durable, at the cut that the receipt names.
 *        EXCLUDED       it was never decided. write_commit can send it now.
 *        HISTORY_ENDED  the database no longer keeps the answer of this key.
 *
 * So keep the whole request before you commit it. The error of an unknown commit
 * carries its key as `settlement_key`. Another request under the same key is
 * refused as `rtdb.ffi/write-refused`. So is a write whose key has expired: that
 * call wrote nothing, and an earlier one under the key may have. A `database_drive` is idempotent: after a
 * 2, do steps 1 and 2 and drive again. An ephemeral database ends with its
 * process or its close, so after a 2 nothing of it is left to settle.
 *
 * ERRORS. The last argument is null or takes an error handle: 0 when the slot is
 * done, otherwise a handle that the caller releases. `error_bytes` reads it as
 * rtdb.embedded.v1.Error, with a stable code. All live errors share 16 MiB. When
 * that is full the handle is 1. Its bytes are static and say that the error was
 * not kept, and the status in them is not that of your call. The status that the
 * slot returned is still right. Handle 1 needs no release.
 *
 * The codes of the interface itself:
 *
 *   invalid_handle    0, 1 or no handle at all
 *   stale_handle      released, or never issued
 *   wrong_handle      names an object of another kind
 *   foreign_handle    issued by another library
 *   handle_limit      the process holds 262144 handles
 *   reentrant_call    a keystore callback called the library
 *   session_stopped   the database stopped after a 2 or a panic
 *   commit_unknown    nobody knows whether the write is durable
 *   drive_unknown     the maintenance did not end
 *   already_open      the directory is open here or in another process
 *   invalid_keystore, keystore_refused, keystore_failed
 *
 * Every other code has the form `<area>/<name>`, such as `rtdb.ffi/closed`.
 *
 * HANDLES. 0 is no handle. A handle carries the library that issued it and the
 * generation of its place in the table, so a released handle never names a later
 * object. `retain` gives another handle of the same object, and each is released
 * once. To release 0 or 1 does nothing.
 *
 * CLOSE. `close` ends the object, for every handle of it, and `release` gives one
 * handle back. The last release of an object closes it too. To close twice is
 * done. Bytes and errors cannot be closed, only released.
 *   - a database: waits for its running calls, then lets go of the directory or
 *     of the memory. An ephemeral one cancels those calls first. What came from
 *     it is refused as `rtdb.ffi/closed` afterwards. Handles of it that are left
 *     do not keep the directory open.
 *   - a session: gives up its open transaction.
 *   - a write: drops its changes. A write that was committed stays.
 *   - a cursor or an operation: as `cancel`.
 *
 * CANCEL. `cancel` asks blocked calls to return and is done at once. A call that
 * it ends returns 1 if nothing had left for the log, and otherwise 2.
 *   - an operation: every call that names it, now or later.
 *   - a statement: the calls on it that run now. The next one runs.
 *   - a session: those, on it and on its statements.
 *   - an ephemeral database: those, of all its sessions.
 *   - a cursor: the call that runs, and the cursor with it. Every later one is
 *     refused as `rtdb.ffi/interrupted`. The three above end no cursor.
 *   - a database of a directory and a write: nothing. Their calls wait for the
 *     disk alone.
 * Bytes and errors are refused as `wrong_handle`.
 *
 * BORROWING. Inputs are borrowed until the call returns, Arrow inputs too, and an
 * input pointer is null or readable for the length beside it. The one exception is
 * `statement_bind_retained`, whose purpose is to keep them. An output is writable
 * and does not overlap another argument, and one that is null or not aligned is
 * refused. A slot that is not done leaves 0 in every handle that it would give.
 *
 * PINNED BYTES. What `bytes` and `error_bytes` give stays valid and unchanged
 * until the last handle of its object is released. That holds through an erase,
 * a `close` of the database and a stopped database.
 *
 * ARROW. `cursor_next` gives the caller an array and a schema, and the caller
 * calls both `release`. They outlive the cursor and the database, but not
 * dlclose. `cursor_next_array` gives the array alone, for the schema that
 * `cursor_schema` gave. An output structure must be empty: its `release` pointer
 * is null before the call, and stays null at the end and after an error.
 * An answer is complete only when a call is done with *has_batch == 0. A cursor
 * that failed once has lost rows, and every later call tells the same error and
 * never the end.
 * `write_rows` and `statement_bind` copy the rows, and the caller releases its
 * array and schema after every status. `statement_bind_retained` takes both and
 * leaves their `release` pointers null. Where it was refused before it took them,
 * a `release` pointer is not null, and the caller still calls it.
 * What an array has under a null is undefined: never show it and never store it.
 *
 * THREADS. Any thread may use any handle, and calls block. Do not call from a
 * worker of a Tokio runtime. A call on a database of a directory runs on the
 * stack of its thread, so give that thread 8 MiB, and those calls run one after
 * another. Calls on one session, statement or cursor do so too. `cancel` does not
 * wait in that line. A process must not use the library after fork() without
 * exec(). The library turns off the core dumps of the process at the first open.
 *
 * TIME. The library reads the clock itself. A database of a directory starts no
 * hidden loop: expiry, deadlines, checkpoints and what is left of an erase run in
 * `database_drive`. Without one, none of them happens. It goes by a clock that
 * does not jump: when the clock of the host does, nothing expires until a drive
 * confirms the time.
 *
 * LIMITS. `memory_bytes` bounds the image of a durable database, at most 1 GiB.
 * The same limit separately bounds what its handles hold: writes under
 * construction, bytes, and arrays until their release. For an ephemeral database
 * it bounds the whole node. Work beyond it is refused before it starts, and goes
 * again after a release. A slot that changes something has the room for its answer
 * first. A process holds at most 262144 handles beside its errors, and the next
 * one is refused as `handle_limit`. All live errors share 16 MiB. The result of a
 * SQL commit counts 16 KiB until its release.
 *
 * AN ERASE CANNOT REACH
 *   - an Arrow array that the caller has not released
 *   - bytes that the caller holds through a handle
 *   - bytes that the caller copied
 *   - a copy of the directory from before the erase, until the host destroys the
 *     host key that opens it
 * An ephemeral database judges its open transactions and cursors every 10 s, and
 * ends one that still reads what an erase took. A caller that must honour an erase
 * releases each array once it has used it.
 *
 * NOT A SECURITY BOUNDARY. Code in this process shares the library's memory: it
 * can read every row and every key that the library holds. An adapter that the
 * host does not trust runs as another process.
 */
#ifndef RTDB_H
#define RTDB_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* The Arrow C data interface, as its specification gives it. */
#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4

struct ArrowSchema {
  const char *format;
  const char *name;
  const char *metadata;
  int64_t flags;
  int64_t n_children;
  struct ArrowSchema **children;
  struct ArrowSchema *dictionary;
  void (*release)(struct ArrowSchema *);
  void *private_data;
};

struct ArrowArray {
  int64_t length;
  int64_t null_count;
  int64_t offset;
  int64_t n_buffers;
  int64_t n_children;
  const void **buffers;
  struct ArrowArray **children;
  struct ArrowArray *dictionary;
  void (*release)(struct ArrowArray *);
  void *private_data;
};

#endif /* ARROW_C_DATA_INTERFACE */

typedef uint64_t RtdbHandle;               /* 0 invalid, 1 emergency error */
typedef struct { const uint8_t *data; size_t length; } RtdbSlice;

/* What every slot returns. */
enum {
  RTDB_DONE    = 0,
  RTDB_REFUSED = 1,
  RTDB_UNKNOWN = 2,
  RTDB_FAILED  = 3
};

/* The algorithms of a host key. v8 wraps the key of a directory, and nothing else. */
enum {
  RTDB_WRAP_AES_256_GCM       = 32,
  RTDB_WRAP_CHACHA20_POLY1305 = 33
};
typedef struct { RtdbSlice id; uint32_t algorithm; } RtdbKey;

/* The host's keys. No private key crosses. The layout is that of the keystores
 * of libbijection and liblogkeeper. Each callback returns 0, 1 or 3.
 *
 * `database_open` calls `wrap` once when it creates a directory, and `unwrap` once
 * at each later opening. `context` is the same for both, and binds the wrapped key
 * to the identity of the database: authenticate it. `capacity` is 4096. v8 never
 * calls `sign`, `agree` and `destroy`.
 *
 * The library copies the struct. It calls `release` once, after the last callback,
 * and before `database_open` returns, whatever that returns. A struct that is null,
 * is misaligned, has another size or has no `release` is refused as
 * `invalid_keystore` and not taken, and neither is one that comes with a
 * `reentrant_call`: those the caller still owns. Only `destroy` may be null. The
 * callbacks come on the thread that opens. They must not call the library: on that
 * thread it is refused with `reentrant_call`. */
typedef struct {
  size_t size;                             /* sizeof(RtdbKeystore) */
  void *ctx;
  int32_t (*sign)(void *ctx, RtdbKey key, RtdbSlice context, RtdbSlice message,
                  uint8_t signature[64]);
  int32_t (*agree)(void *ctx, RtdbKey key, RtdbSlice context,
                   RtdbSlice peer_public, uint8_t shared[32]);
  int32_t (*wrap)(void *ctx, RtdbKey key, RtdbSlice context,
                  const uint8_t directory_key[32],
                  uint8_t *out, size_t capacity, size_t *written);
  int32_t (*unwrap)(void *ctx, RtdbKey key, RtdbSlice context, RtdbSlice wrapped,
                    uint8_t directory_key[32]);  /* writes exactly 32 bytes */
  int32_t (*destroy)(void *ctx, RtdbKey key);    /* may be NULL */
  void (*release)(void *ctx);                    /* once, after the last call */
} RtdbKeystore;

/* What `session_action` does. */
enum {
  RTDB_AUTOCOMMIT_OFF = 0,
  RTDB_AUTOCOMMIT_ON  = 1,                 /* commits an open transaction */
  RTDB_BEGIN          = 2,
  RTDB_COMMIT         = 3,                 /* as an ADBC connection does */
  RTDB_ROLLBACK       = 4,
  RTDB_COMMIT_SYNC    = 5,                 /* an aborted one is an error */
  RTDB_COMMIT_ASYNC   = 6,
  RTDB_ROLLBACK_TX    = 7
};

#define E RtdbHandle *error                /* may be NULL */
typedef struct RtdbAbi {
  uint32_t major;                          /* 8 */
  size_t size;                             /* sizeof(RtdbAbi) */

  /* Generic */
  /*  1 */ int32_t (*retain)(RtdbHandle handle, RtdbHandle *out, E);
  /*  2 */ int32_t (*release)(RtdbHandle handle, E);
  /*  3 */ int32_t (*close)(RtdbHandle handle, E);
  /*  4 */ int32_t (*cancel)(RtdbHandle handle, E);
  /*  5 */ int32_t (*bytes)(RtdbHandle handle, RtdbSlice *out, E);          /* pins */
  /*  6 */ int32_t (*error_bytes)(RtdbHandle error_handle, RtdbSlice *out, E);

  /* Database. `config` is an OpenConfig, `status` a DatabaseStatus of either kind,
   * `request` a DriveRequest and `report` a DriveReport. */
  /*  7 */ int32_t (*database_open)(RtdbSlice config, const RtdbKeystore *keystore,
                                    size_t memory_bytes, RtdbHandle *database, E);
  /*  8 */ int32_t (*database_open_ephemeral)(RtdbSlice name, size_t memory_bytes,
                                              RtdbHandle *database, E);
  /*  9 */ int32_t (*database_status)(RtdbHandle database, RtdbHandle *status, E);
  /* 10 */ int32_t (*database_drive)(RtdbHandle database, RtdbSlice request,
                                     RtdbHandle *report, E);

  /* Write: one atomic request. `request` is a WriteRequest, `change` a Change and
   * `receipt` a Receipt. `table` is the text app.<name>. The columns of the rows
   * are _id and _place (binary), _units (list of binary) and, where the table has
   * them, _valid_from, _valid_to and _expires, then those of the table.
   * A refused change leaves the write as it was. The first commit or settle seals
   * it: more changes are refused, and a repeat answers the same receipt. */
  /* 11 */ int32_t (*write_open)(RtdbHandle database, RtdbSlice request,
                                 RtdbHandle *write, E);
  /* 12 */ int32_t (*write_change)(RtdbHandle write, RtdbSlice change, E);
  /* 13 */ int32_t (*write_rows)(RtdbHandle write, RtdbSlice table,
                                 const struct ArrowArray *array,
                                 const struct ArrowSchema *schema, E);
  /* 14 */ int32_t (*write_commit)(RtdbHandle write, RtdbHandle *receipt, E);
  /* 15 */ int32_t (*commit_settle)(RtdbHandle write, RtdbHandle *receipt, E);

  /* Query and cursor. `request` is a QueryRequest for rows or a count. The cursor
   * goes to the last row at one cut, whose position is the schema metadata
   * `rtdb.position`, and the limit of the query is the rows of one batch.
   * `cursor_consumer_error` says that the caller could not take a batch. */
  /* 16 */ int32_t (*database_query)(RtdbHandle database, RtdbSlice request,
                                     RtdbHandle *cursor, E);
  /* 17 */ int32_t (*cursor_schema)(RtdbHandle cursor, struct ArrowSchema *out, E);
  /* 18 */ int32_t (*cursor_next)(RtdbHandle cursor, struct ArrowArray *array,
                                  struct ArrowSchema *schema, uint32_t *has_batch, E);
  /* 19 */ int32_t (*cursor_next_array)(RtdbHandle cursor, struct ArrowArray *array,
                                        uint32_t *has_batch, E);
  /* 20 */ int32_t (*cursor_consumer_error)(RtdbHandle cursor, E);

  /* SQL session. `settings` is an rtdb.session.v1.Settings and `characteristics`
   * an rtdb.session.v1.TxnCharacteristics, each absent where its pointer is null.
   * `asynchronous` is 0 or 1, and `result` a CommitResult. An abort is done and not
   * refused there: the result says so, with the reason.
   * An `operation` lets another thread cancel the calls that name it. */
  /* 21 */ int32_t (*session_open)(RtdbHandle database, RtdbSlice name,
                                   RtdbSlice application_name, RtdbHandle *session, E);
  /* 22 */ int32_t (*session_configure)(RtdbHandle session, RtdbHandle operation,
                                        RtdbSlice settings, RtdbSlice characteristics, E);
  /* 23 */ int32_t (*session_action)(RtdbHandle session, RtdbHandle operation,
                                     uint32_t action, E);
  /* 24 */ int32_t (*session_commit_result)(RtdbHandle session, RtdbHandle operation,
                                            uint32_t asynchronous, RtdbHandle *result, E);
  /* 25 */ int32_t (*session_driver_info)(RtdbHandle session, RtdbHandle *info, E);
  /* 26 */ int32_t (*operation_new)(RtdbHandle session, RtdbHandle *operation, E);

  /* SQL statement. `source` is SQL, or the table [schema.]name where `bulk` is 1.
   * An update gives -1 where the number of rows is not known. `statement_bind`
   * copies the rows. `statement_bind_retained` takes both structures, and keeps the
   * buffers of the caller until they are not needed. */
  /* 27 */ int32_t (*statement_new)(RtdbHandle session, RtdbSlice source, uint32_t bulk,
                                    RtdbHandle *statement, E);
  /* 28 */ int32_t (*statement_set_sql)(RtdbHandle statement, RtdbSlice source, E);
  /* 29 */ int32_t (*statement_prepare)(RtdbHandle statement, RtdbHandle operation, E);
  /* 30 */ int32_t (*statement_bind)(RtdbHandle statement, const struct ArrowArray *array,
                                     const struct ArrowSchema *schema, E);
  /* 31 */ int32_t (*statement_bind_retained)(RtdbHandle statement, struct ArrowArray *array,
                                              struct ArrowSchema *schema, E);
  /* 32 */ int32_t (*statement_schema)(RtdbHandle statement, RtdbHandle operation,
                                       uint32_t parameters, struct ArrowSchema *out, E);
  /* 33 */ int32_t (*statement_schema_with_parameters)(
               RtdbHandle statement, RtdbHandle operation,
               const struct ArrowSchema *parameters, struct ArrowSchema *out, E);
  /* 34 */ int32_t (*statement_query)(RtdbHandle statement, RtdbHandle operation,
                                      RtdbHandle *cursor, E);
  /* 35 */ int32_t (*statement_update)(RtdbHandle statement, RtdbHandle operation,
                                       int64_t *affected, E);
} RtdbAbi;
#undef E

const RtdbAbi *rtdb_abi_v8(void);          /* the only symbol */

#ifdef __cplusplus
}
#endif

#endif /* RTDB_H */
