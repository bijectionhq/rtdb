/* Directory SQL. Use this table's directory slots for all handles, including
 * cursors returned by query. The same ownership and pointer rules apply. */
#ifndef RTDB_SQL_H
#define RTDB_SQL_H
#include "rtdb_embedded.h"
#ifdef __cplusplus
extern "C" {
#endif

typedef struct RtdbSqlAbi {
  uint32_t major;                         /* 1 */
  size_t size;                            /* sizeof(RtdbSqlAbi) */
  const RtdbEmbeddedAbi *directory;
  /* UTF-8 SELECT * or SELECT COUNT(*) FROM app.<table>, across all places
   * and valid times, at one committed cut. Other statements are refused. */
  int32_t (*query)(RtdbHandle database, RtdbSlice source,
                   RtdbHandle *cursor, RtdbHandle *error);
} RtdbSqlAbi;

const RtdbSqlAbi *rtdb_sql_v1(void);
#ifdef __cplusplus
}
#endif
#endif
