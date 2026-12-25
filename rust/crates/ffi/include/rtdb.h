#ifndef RTDB_ABI_V5_H
#define RTDB_ABI_V5_H
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef uint64_t RtdbHandle;
typedef struct {
    const uint8_t *data;
    size_t length;
} RtdbSlice;

typedef struct RtdbCommitResult {
    int64_t tx_id;
    int64_t system_time_micros;
    RtdbHandle diagnostic;
    uint32_t kind;
    uint32_t reserved;
} RtdbCommitResult;

#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE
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
#endif

/* Complete function table for ABI major 5.
 * Every function pointer is non-null; any incompatible change publishes a new major.
 * Calls are blocking and return 0 on success, 1 on failure with an owned error handle.
 * Errors decode as rtdb.error.v1.Error protobuf bytes via error_bytes (no SQLSTATE, no Transit).
 * Settings and transaction characteristics cross via session_configure as rtdb.session.v1 protobuf bytes.
 * Values cross solely via the Arrow C Data Interface.
 * Until a call returns, an input pointer is null or readable for the length beside it, and an output pointer is null
 * or writable, aligned and disjoint from every other argument. An Arrow structure is valid as that interface says.
 * What an array that the engine hands out has under a null is undefined: never show it and never store it.
 * session_open and session_open_as require non-empty database and application_name strings.
 * Authentication mode 0 uses the configured in-process development owner.
 * Modes 2 and 3 authenticate by password and OAuth client credentials, respectively.
 * Authentication mode 1 is reserved.
 *
 * Erasure. The engine judges the read of every open transaction and of every open cursor every 10 s, whether or not the
 * caller calls again. When an erase that such a read misses runs out, or no judgement answers for 30 s, the engine lets
 * its rows go: a transaction fails and refuses work until it is rolled back, and a cursor answers the error at its next
 * call. A call that is under way is stopped, except a write that is already with its writer.
 * The engine cannot reach what it handed out: an ArrowArray keeps its rows until the caller calls its release, for as
 * long as that takes. A caller that must honour an erase releases each array once it has used it.
 */
typedef struct RtdbAbi {
    uint32_t major;
    size_t size;

    int32_t (*database_attach)(
        const uint8_t *config, size_t config_length,
        const uint8_t *name, size_t name_length,
        size_t memory_bytes,
        RtdbHandle *out, RtdbHandle *error);

    int32_t (*database_attach_scoped)(
        const uint8_t *config, size_t config_length,
        const uint8_t *name, size_t name_length,
        size_t memory_bytes,
        RtdbHandle *out, RtdbHandle *scope, RtdbHandle *error);

    int32_t (*database_open_ephemeral)(
        const uint8_t *name, size_t name_length,
        size_t memory_bytes,
        RtdbHandle *out, RtdbHandle *error);

    int32_t (*database_serving_scope)(RtdbHandle database, RtdbHandle *out, RtdbHandle *error);
    /* Each port is -1 when its service is absent.
     * Both services use the node's one TLS client port (ALPN postgresql or h2), except when the local deployment
     * names a plaintext loopback listener for that protocol. */
    int32_t (*database_pgwire_port)(RtdbHandle database, int32_t *out, RtdbHandle *error);
    int32_t (*database_pgwire_client_host)(RtdbHandle database, uint8_t *out, size_t capacity, size_t *length, RtdbHandle *error);
    int32_t (*database_flight_sql_port)(RtdbHandle database, int32_t *out, RtdbHandle *error);
    int32_t (*database_catalog_status)(RtdbHandle database, RtdbHandle *out, RtdbHandle *error);

    int32_t (*database_auth_method)(
        RtdbHandle database,
        const uint8_t *user, size_t user_length,
        const uint8_t *remote, size_t remote_length,
        uint32_t *out, RtdbHandle *error);

    /* remote is the address of the caller, as for database_auth_method. The login rules are read again over the name that was
     * proved, so a login by a method that they do not give to that name is refused. session_open names no address: rules that
     * name one refuse it. */
    int32_t (*database_authenticate)(
        RtdbHandle database, uint32_t mode,
        const uint8_t *user, size_t user_length,
        const uint8_t *secret, size_t secret_length,
        const uint8_t *remote, size_t remote_length,
        RtdbHandle *out, RtdbHandle *error);

    int32_t (*database_start_device_auth)(
        RtdbHandle database, const uint8_t *user, size_t user_length, const uint8_t *remote, size_t remote_length,
        RtdbHandle *out, RtdbHandle *error);
    int32_t (*device_auth_url)(RtdbHandle challenge, RtdbHandle *out, RtdbHandle *error);
    int32_t (*device_auth_wait)(RtdbHandle challenge, RtdbHandle *out, RtdbHandle *error);
    int32_t (*principal_user_id)(RtdbHandle principal, RtdbHandle *out, RtdbHandle *error);
    int32_t (*memory_used)(RtdbHandle database, size_t *out, RtdbHandle *error);

    int32_t (*retain)(RtdbHandle handle, RtdbHandle *out, RtdbHandle *error);
    int32_t (*release)(RtdbHandle handle, RtdbHandle *error);
    int32_t (*close)(RtdbHandle handle, RtdbHandle *error);
    int32_t (*error_bytes)(RtdbHandle handle, RtdbSlice *out, RtdbHandle *error);
    int32_t (*bytes)(RtdbHandle handle, RtdbSlice *out, RtdbHandle *error);

    int32_t (*session_open)(
        RtdbHandle database,
        const uint8_t *name, size_t name_length,
        const uint8_t *application_name, size_t application_name_length,
        uint32_t authentication,
        const uint8_t *user, size_t user_length,
        const uint8_t *secret, size_t secret_length,
        RtdbHandle *out, RtdbHandle *error);

    int32_t (*session_open_as)(
        RtdbHandle database,
        const uint8_t *name, size_t name_length,
        const uint8_t *application_name, size_t application_name_length,
        RtdbHandle principal,
        RtdbHandle *out, RtdbHandle *error);

    int32_t (*session_user_id)(RtdbHandle session, RtdbHandle *out, RtdbHandle *error);

    int32_t (*session_configure)(
        RtdbHandle session, RtdbHandle operation,
        const uint8_t *settings_proto, size_t settings_length,
        const uint8_t *txn_proto, size_t txn_length,
        RtdbHandle *error);

    int32_t (*session_action)(RtdbHandle session, RtdbHandle operation, uint32_t action, RtdbHandle *error);
    int32_t (*session_commit_result)(
        RtdbHandle session, RtdbHandle operation, uint32_t asynchronous, RtdbCommitResult *out, RtdbHandle *error);
    int32_t (*session_driver_info)(RtdbHandle session, RtdbHandle *out, RtdbHandle *error);

    int32_t (*operation_new)(RtdbHandle session, RtdbHandle *out, RtdbHandle *error);
    int32_t (*cancel)(RtdbHandle operation_or_cursor, RtdbHandle *error);

    int32_t (*statement_new)(
        RtdbHandle session, const uint8_t *source, size_t length, uint32_t bulk, RtdbHandle *out, RtdbHandle *error);
    int32_t (*statement_set_sql)(RtdbHandle statement, const uint8_t *source, size_t length, RtdbHandle *error);
    int32_t (*statement_prepare)(RtdbHandle statement, RtdbHandle operation, RtdbHandle *error);
    int32_t (*statement_bind)(RtdbHandle statement, struct ArrowArray *array, struct ArrowSchema *schema, RtdbHandle *error);
    int32_t (*statement_bind_retained)(RtdbHandle statement, struct ArrowArray *array, struct ArrowSchema *schema, RtdbHandle *error);
    int32_t (*statement_schema)(RtdbHandle statement, RtdbHandle operation, uint32_t parameters, struct ArrowSchema *out, RtdbHandle *error);
    int32_t (*statement_schema_with_parameters)(
        RtdbHandle statement, RtdbHandle operation, const struct ArrowSchema *parameters, struct ArrowSchema *out, RtdbHandle *error);
    int32_t (*statement_query)(RtdbHandle statement, RtdbHandle operation, RtdbHandle *out, RtdbHandle *error);
    int32_t (*statement_update)(RtdbHandle statement, RtdbHandle operation, int64_t *affected, RtdbHandle *error);

    int32_t (*cursor_schema)(RtdbHandle cursor, struct ArrowSchema *out, RtdbHandle *error);
    /* A result is complete only when a call succeeds with *has_batch == 0. A cursor that failed once has lost rows: every
     * later call answers the same error, never the end. */
    int32_t (*cursor_next)(RtdbHandle cursor, struct ArrowArray *array, struct ArrowSchema *schema, uint32_t *has_batch, RtdbHandle *error);
    int32_t (*cursor_next_array)(RtdbHandle cursor, struct ArrowArray *array, uint32_t *has_batch, RtdbHandle *error);
    int32_t (*cursor_consumer_error)(RtdbHandle cursor, RtdbHandle *error);
} RtdbAbi;

/* Single exported symbol returning the immutable ABI v5 function table. */
const RtdbAbi *rtdb_abi_v5(void);

#ifdef __cplusplus
}
#endif
#endif
