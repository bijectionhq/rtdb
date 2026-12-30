#ifndef RTDB_TYPES_H
#define RTDB_TYPES_H
#include <stddef.h>
#include <stdint.h>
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

/* Before accessing a byte span, Arrow input header or output slot, the
 * library rejects a range whose end address would wrap.
 * A wrapping diagnostic slot is ignored without changing the status.
 * The caller must still supply live storage for each addressable range.
 * Output storage may be uninitialized except for ArrowArray.release and
 * ArrowSchema.release, which the caller must set to NULL for an empty slot.
 * Every output, including the diagnostic, must be exclusive and disjoint
 * from all other arguments and their backing storage.
 * Each nonempty input span must be readable in one allocation and immutable
 * until the call returns.
 * Arrow input headers must be fully initialized.
 * A live schema lends its immutable tree recursively, including dictionaries.
 * Each non-null, aligned child pointer array with an addressable extent
 * must be readable in one allocation.
 * For non-null metadata, supply one immutable allocation covering each
 * native-endian int32_t count and length and each payload through the
 * declared pairs or the first negative count or length.
 * Stop before any prefix that would wrap or exceed PTRDIFF_MAX bytes.
 * The library rejects a wrapping first byte of a schema format or name.
 * For each addressable non-null string, supply immutable storage through
 * the first NUL in one allocation within PTRDIFF_MAX bytes.
 * Conversion requires a UTF-8 format and permits an absent or UTF-8 name.
 * A live array and schema pair must describe the same Arrow C Data export.
 * Keep borrowed trees and buffers live and immutable until the call returns.
 * A transferred header may move before release.
 * Its backing must remain live and immutable until release, and its release
 * callback must accept the moved header on any thread. */

/* What every slot returns. */
enum {
  RTDB_DONE    = 0,
  RTDB_REFUSED = 1,
  RTDB_UNKNOWN = 2,
  RTDB_FAILED  = 3
};

/* The algorithms of a host key. The library wraps the key of a directory, and nothing else. */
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
 * to the identity of the database: authenticate it. `capacity` is 4096. The library never
 * calls `sign`, `agree` and `destroy`.
 *
 * Supply a readable size word and, if it matches sizeof(RtdbKeystore),
 * a fully initialized table that stays immutable while the library copies it.
 * Keep ctx and the callbacks live through release.
 * Callback input bytes are read-only and all borrowed buffers and the
 * written slot are valid only until the callback returns.
 * On success wrap writes between 1 and capacity bytes and sets *written
 * to that count.
 * No callback may write past its output even on failure.
 *
 * The library copies the struct. It calls `release` once, after the last callback,
 * and before `database_open` returns, whatever that returns. A struct that is null,
 * is misaligned, wraps the address space, has another size or has no `release` is refused as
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

#endif
