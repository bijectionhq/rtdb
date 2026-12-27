/* The directory engine. Build rtdb-ffi and obtain this complete table once.
 * Handles belong to this library. Release each returned handle once and keep
 * byte handles alive while borrowing their slices. A caller owns each Arrow
 * output until it invokes the Arrow release callback. Input buffers must stay
 * readable for the call. Output slots must be writable and may not overlap.
 * Requests and answers use rtdb.proto. Calls block on the calling thread. */
#ifndef RTDB_EMBEDDED_H
#define RTDB_EMBEDDED_H
#ifdef __cplusplus
extern "C" {
#endif
#include "rtdb_types.h"

#define E RtdbHandle *error                /* may be NULL */
typedef struct RtdbEmbeddedAbi {
  uint32_t major;                          /*  1 */
  size_t size;                             /* sizeof(RtdbEmbeddedAbi) */

  /* Generic */
  /*  1 */ int32_t (*retain)(RtdbHandle handle, RtdbHandle *out, E);
  /*  2 */ int32_t (*release)(RtdbHandle handle, E);
  /*  3 */ int32_t (*close)(RtdbHandle handle, E);
  /*  4 */ int32_t (*cancel)(RtdbHandle handle, E);
  /*  5 */ int32_t (*bytes)(RtdbHandle handle, RtdbSlice *out, E);          /* pins */
  /*  6 */ int32_t (*error_bytes)(RtdbHandle error_handle, RtdbSlice *out, E);

  /* Database. `config` is an OpenConfig, `status` a DatabaseStatus,
   * `request` a DriveRequest and `report` a DriveReport. */
  /*  7 */ int32_t (*database_open)(RtdbSlice config, const RtdbKeystore *keystore,
                                    size_t memory_bytes, RtdbHandle *database, E);
  /*  8 */ int32_t (*database_status)(RtdbHandle database, RtdbHandle *status, E);
  /*  9 */ int32_t (*database_drive)(RtdbHandle database, RtdbSlice request,
                                     RtdbHandle *report, E);

  /* Write: one atomic request. `request` is a WriteRequest, `change` a Change and
   * `receipt` a Receipt. `table` is the text app.<name>. The columns of the rows
   * are _id and _place (binary), _units (list of binary) and, where the table has
   * them, _valid_from, _valid_to and _expires, then those of the table.
   * A refused change leaves the write as it was. The first commit or settle seals
   * it: more changes are refused, and a repeat answers the same receipt. */
  /* 10 */ int32_t (*write_open)(RtdbHandle database, RtdbSlice request,
                                 RtdbHandle *write, E);
  /* 11 */ int32_t (*write_change)(RtdbHandle write, RtdbSlice change, E);
  /* 12 */ int32_t (*write_rows)(RtdbHandle write, RtdbSlice table,
                                 const struct ArrowArray *array,
                                 const struct ArrowSchema *schema, E);
  /* 13 */ int32_t (*write_commit)(RtdbHandle write, RtdbHandle *receipt, E);
  /* 14 */ int32_t (*commit_settle)(RtdbHandle write, RtdbHandle *receipt, E);

  /* Query and cursor. `request` is a QueryRequest for rows or a count. The cursor
   * goes to the last row at one cut, whose position is the schema metadata
   * `rtdb.position`, and the limit of the query is the rows of one batch.
   * `cursor_consumer_error` says that the caller could not take a batch. */
  /* 15 */ int32_t (*database_query)(RtdbHandle database, RtdbSlice request,
                                     RtdbHandle *cursor, E);
  /* 16 */ int32_t (*cursor_schema)(RtdbHandle cursor, struct ArrowSchema *out, E);
  /* 17 */ int32_t (*cursor_next)(RtdbHandle cursor, struct ArrowArray *array,
                                  struct ArrowSchema *schema, uint32_t *has_batch, E);
  /* 18 */ int32_t (*cursor_next_array)(RtdbHandle cursor, struct ArrowArray *array,
                                        uint32_t *has_batch, E);
  /* 19 */ int32_t (*cursor_consumer_error)(RtdbHandle cursor, E);
} RtdbEmbeddedAbi;
#undef E
const RtdbEmbeddedAbi *rtdb_embedded_v1(void);
#ifdef __cplusplus
}
#endif
#endif
