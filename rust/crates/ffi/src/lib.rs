//! Versioned blocking C ABI (`rtdb_abi_v2()`); ownership and thread-safety requirements are in `include/rtdb.h`.
#![recursion_limit = "256"]
mod arrow;
mod auth;
mod handles;
mod region;
mod statement;

use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use prost::Message as _;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use handles::Handle;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct RtdbSlice {
    pub data: *const u8,
    pub length: usize,
}

#[repr(C)]
#[derive(Default)]
pub struct RtdbCommitResult {
    pub tx_id: i64,
    pub system_time_micros: i64,
    pub diagnostic: u64,
    pub kind: u32,
    pub reserved: u32,
}

impl From<rtdb_session::connection::CommitResult> for RtdbCommitResult {
    fn from(result: rtdb_session::connection::CommitResult) -> Self {
        use rtdb_session::connection::CommitResult;

        match result {
            CommitResult::NoTransaction => Self::default(),
            CommitResult::Submitted(tx) => Self { tx_id: tx.tx_id.0, kind: 1, ..Self::default() },
            CommitResult::Executed(tx) => {
                let key = tx.tx_key();
                Self {
                    tx_id: key.tx_id.0,
                    system_time_micros: key.system_time.0,
                    diagnostic: tx.error().map_or(0, |error| handles::diagnostic(error.clone())),
                    kind: if tx.committed() { 2 } else { 3 },
                    reserved: 0,
                }
            }
        }
    }
}

/// Complete, mandatory function table for ABI major 2 (Pass N §3.5, I12-21).
/// Every entry is a non-null `extern "C"` function pointer; any change is a new major.
#[repr(C)]
pub struct RtdbAbi {
    pub major: u32,
    pub size: usize,
    pub database_attach: unsafe extern "C" fn(
        config: *const u8, config_length: usize,
        name: *const u8, name_length: usize,
        memory_bytes: usize,
        properties: *const u8, properties_length: usize,
        out: *mut u64, error: *mut u64,
    ) -> i32,
    pub database_attach_scoped: unsafe extern "C" fn(
        config: *const u8, config_length: usize,
        name: *const u8, name_length: usize,
        memory_bytes: usize,
        properties: *const u8, properties_length: usize,
        out: *mut u64, scope: *mut u64, error: *mut u64,
    ) -> i32,
    pub database_open_ephemeral: unsafe extern "C" fn(
        name: *const u8, name_length: usize,
        memory_bytes: usize,
        out: *mut u64, error: *mut u64,
    ) -> i32,
    pub database_serving_scope: unsafe extern "C" fn(database: u64, out: *mut u64, error: *mut u64) -> i32,
    pub database_pgwire_port: unsafe extern "C" fn(database: u64, out: *mut i32, error: *mut u64) -> i32,
    pub database_pgwire_client_host: unsafe extern "C" fn(database: u64, out: *mut u8, capacity: usize, length: *mut usize, error: *mut u64) -> i32,
    pub database_read_only_pgwire_port: unsafe extern "C" fn(database: u64, out: *mut i32, error: *mut u64) -> i32,
    pub database_read_only_pgwire_client_host: unsafe extern "C" fn(database: u64, out: *mut u8, capacity: usize, length: *mut usize, error: *mut u64) -> i32,
    pub database_flight_sql_port: unsafe extern "C" fn(database: u64, out: *mut i32, error: *mut u64) -> i32,
    pub database_healthz_port: unsafe extern "C" fn(database: u64, out: *mut i32, error: *mut u64) -> i32,
    pub database_catalog_status: unsafe extern "C" fn(database: u64, out: *mut u64, error: *mut u64) -> i32,
    pub database_auth_method: unsafe extern "C" fn(
        database: u64,
        user: *const u8, user_length: usize,
        remote: *const u8, remote_length: usize,
        out: *mut u32, error: *mut u64,
    ) -> i32,
    pub database_authenticate: unsafe extern "C" fn(
        database: u64, mode: u32,
        user: *const u8, user_length: usize,
        secret: *const u8, secret_length: usize,
        out: *mut u64, error: *mut u64,
    ) -> i32,
    pub database_start_device_auth: unsafe extern "C" fn(
        database: u64, user: *const u8, user_length: usize, out: *mut u64, error: *mut u64,
    ) -> i32,
    pub device_auth_url: unsafe extern "C" fn(handle: u64, out: *mut u64, error: *mut u64) -> i32,
    pub device_auth_wait: unsafe extern "C" fn(handle: u64, out: *mut u64, error: *mut u64) -> i32,
    pub principal_user_id: unsafe extern "C" fn(handle: u64, out: *mut u64, error: *mut u64) -> i32,
    pub memory_used: unsafe extern "C" fn(database: u64, out: *mut usize, error: *mut u64) -> i32,
    pub retain: unsafe extern "C" fn(handle: u64, out: *mut u64, error: *mut u64) -> i32,
    pub release: unsafe extern "C" fn(handle: u64, error: *mut u64) -> i32,
    pub close: unsafe extern "C" fn(handle: u64, error: *mut u64) -> i32,
    pub error_bytes: unsafe extern "C" fn(handle: u64, out: *mut RtdbSlice, error: *mut u64) -> i32,
    pub bytes: unsafe extern "C" fn(handle: u64, out: *mut RtdbSlice, error: *mut u64) -> i32,
    pub session_open: unsafe extern "C" fn(
        database: u64,
        name: *const u8, name_length: usize,
        application_name: *const u8, application_name_length: usize,
        authentication: u32,
        user: *const u8, user_length: usize,
        secret: *const u8, secret_length: usize,
        out: *mut u64, error: *mut u64,
    ) -> i32,
    pub session_open_as: unsafe extern "C" fn(
        database: u64,
        name: *const u8, name_length: usize,
        application_name: *const u8, application_name_length: usize,
        principal: u64,
        out: *mut u64, error: *mut u64,
    ) -> i32,
    pub session_user_id: unsafe extern "C" fn(handle: u64, out: *mut u64, error: *mut u64) -> i32,
    pub session_configure: unsafe extern "C" fn(
        handle: u64, operation: u64,
        settings_proto: *const u8, settings_length: usize,
        txn_proto: *const u8, txn_length: usize,
        error: *mut u64,
    ) -> i32,
    pub session_action: unsafe extern "C" fn(handle: u64, operation: u64, action: u32, error: *mut u64) -> i32,
    pub session_commit_result: unsafe extern "C" fn(
        handle: u64, operation: u64, asynchronous: u32, out: *mut RtdbCommitResult, error: *mut u64,
    ) -> i32,
    pub session_driver_info: unsafe extern "C" fn(handle: u64, out: *mut u64, error: *mut u64) -> i32,
    pub operation_new: unsafe extern "C" fn(session: u64, out: *mut u64, error: *mut u64) -> i32,
    pub cancel: unsafe extern "C" fn(handle: u64, error: *mut u64) -> i32,
    pub statement_new: unsafe extern "C" fn(
        session: u64, source: *const u8, length: usize, bulk: u32, out: *mut u64, error: *mut u64,
    ) -> i32,
    pub statement_set_sql: unsafe extern "C" fn(handle: u64, source: *const u8, length: usize, error: *mut u64) -> i32,
    pub statement_prepare: unsafe extern "C" fn(handle: u64, operation: u64, error: *mut u64) -> i32,
    pub statement_bind: unsafe extern "C" fn(
        handle: u64, array: *mut FFI_ArrowArray, schema: *mut FFI_ArrowSchema, error: *mut u64,
    ) -> i32,
    pub statement_bind_retained: unsafe extern "C" fn(
        handle: u64, array: *mut FFI_ArrowArray, schema: *mut FFI_ArrowSchema, error: *mut u64,
    ) -> i32,
    pub statement_schema: unsafe extern "C" fn(
        handle: u64, operation: u64, parameters: u32, out: *mut FFI_ArrowSchema, error: *mut u64,
    ) -> i32,
    pub statement_schema_with_parameters: unsafe extern "C" fn(
        handle: u64, operation: u64, parameters: *const FFI_ArrowSchema, out: *mut FFI_ArrowSchema, error: *mut u64,
    ) -> i32,
    pub statement_query: unsafe extern "C" fn(handle: u64, operation: u64, out: *mut u64, error: *mut u64) -> i32,
    pub statement_update: unsafe extern "C" fn(handle: u64, operation: u64, affected: *mut i64, error: *mut u64) -> i32,
    pub cursor_schema: unsafe extern "C" fn(handle: u64, out: *mut FFI_ArrowSchema, error: *mut u64) -> i32,
    pub cursor_next: unsafe extern "C" fn(
        handle: u64, out_array: *mut FFI_ArrowArray, out_schema: *mut FFI_ArrowSchema, has_batch: *mut u32, error: *mut u64,
    ) -> i32,
    pub cursor_next_array: unsafe extern "C" fn(
        handle: u64, out_array: *mut FFI_ArrowArray, has_batch: *mut u32, error: *mut u64,
    ) -> i32,
    pub cursor_consumer_error: unsafe extern "C" fn(handle: u64, error: *mut u64) -> i32,
}

static ABI_V2: RtdbAbi = RtdbAbi {
    major: 2,
    size: std::mem::size_of::<RtdbAbi>(),
    database_attach,
    database_attach_scoped,
    database_open_ephemeral,
    database_serving_scope,
    database_pgwire_port,
    database_pgwire_client_host,
    database_read_only_pgwire_port,
    database_read_only_pgwire_client_host,
    database_flight_sql_port,
    database_healthz_port,
    database_catalog_status,
    database_auth_method,
    database_authenticate: auth::database_authenticate,
    database_start_device_auth: auth::database_start_device_auth,
    device_auth_url: auth::device_auth_url,
    device_auth_wait: auth::device_auth_wait,
    principal_user_id: auth::principal_user_id,
    memory_used,
    retain,
    release,
    close,
    error_bytes,
    bytes: read_bytes,
    session_open,
    session_open_as: auth::session_open_as,
    session_user_id: auth::session_user_id,
    session_configure,
    session_action,
    session_commit_result,
    session_driver_info,
    operation_new,
    cancel,
    statement_new,
    statement_set_sql,
    statement_prepare,
    statement_bind,
    statement_bind_retained,
    statement_schema,
    statement_schema_with_parameters,
    statement_query,
    statement_update,
    cursor_schema,
    cursor_next,
    cursor_next_array,
    cursor_consumer_error,
};

/// Single exported C ABI entry point returning the complete ABI v2 function table.
#[unsafe(no_mangle)]
pub extern "C" fn rtdb_abi_v2() -> *const RtdbAbi {
    &ABI_V2
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("rtdb.ffi/invalid-argument", message)
}
fn closed() -> Anomaly {
    Anomaly::incorrect("rtdb.ffi/closed", "The native resource is closed")
}
fn cancelled() -> Anomaly {
    Anomaly::new(AnomalyCategory::Interrupted, "rtdb.ffi/interrupted", "Operation was cancelled")
}
fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(|| invalid("Allocation size exceeds usize"))
}
fn mul(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(|| invalid("Allocation size exceeds usize"))
}

unsafe fn output<'a, T>(pointer: *mut T) -> Result<&'a mut T> {
    unsafe { pointer.as_mut() }.ok_or_else(|| invalid("Output pointer is null"))
}
unsafe fn bytes<'a>(pointer: *const u8, length: usize) -> Result<&'a [u8]> {
    if length == 0 {
        return Ok(&[]);
    }
    if pointer.is_null() || length > isize::MAX as usize {
        return Err(invalid("Input pointer or length is invalid"));
    }
    Ok(unsafe { std::slice::from_raw_parts(pointer, length) })
}
unsafe fn text<'a>(pointer: *const u8, length: usize) -> Result<&'a str> {
    std::str::from_utf8(unsafe { bytes(pointer, length) }?).map_err(|_| invalid("Text input is not UTF-8"))
}
unsafe fn optional_text<'a>(data: *const u8, length: usize) -> Result<Option<&'a str>> {
    if data.is_null() && length == 0 {
        Ok(None)
    } else {
        unsafe { text(data, length).map(Some) }
    }
}
unsafe fn call(error: *mut u64, work: impl FnOnce() -> Result<()>) -> i32 {
    if error.is_null() {
        return 1;
    }
    unsafe { *error = 0; }
    let result = catch_unwind(AssertUnwindSafe(work))
        .unwrap_or_else(|_| Err(Anomaly::fault("rtdb.ffi/panic", "A native call panicked")));
    match result {
        Ok(()) => 0,
        Err(failure) => {
            unsafe { *error = catch_unwind(AssertUnwindSafe(|| handles::diagnostic(failure))).unwrap_or(1); }
            1
        }
    }
}

unsafe extern "C" fn database_attach(
    config: *const u8, config_length: usize, name: *const u8, name_length: usize, memory_bytes: usize,
    properties: *const u8, properties_length: usize, out: *mut u64, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            *out = 0;
            let region = attach_region(config, config_length, name, name_length, memory_bytes, properties, properties_length)?;
            *out = handles::insert(Handle::Database(Arc::new(region::DatabaseHandle(region))))?;
            Ok(())
        })
    }
}

unsafe extern "C" fn database_attach_scoped(
    config: *const u8, config_length: usize, name: *const u8, name_length: usize, memory_bytes: usize,
    properties: *const u8, properties_length: usize, out: *mut u64, scope: *mut u64, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            if out == scope {
                return Err(invalid("Database and scope outputs must be distinct"));
            }
            let out = output(out)?;
            *out = 0;
            let scope = output(scope)?;
            *scope = 0;
            let region = attach_region(config, config_length, name, name_length, memory_bytes, properties, properties_length)?;
            let opened_scope = scope_handle(&region)?;
            match handles::insert(Handle::Database(Arc::new(region::DatabaseHandle(region)))) {
                Ok(database) => {
                    *out = database;
                    *scope = opened_scope;
                    Ok(())
                }
                Err(error) => {
                    let _ = handles::release(opened_scope);
                    Err(error)
                }
            }
        })
    }
}

unsafe extern "C" fn database_open_ephemeral(
    name: *const u8, name_length: usize, memory_bytes: usize, out: *mut u64, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            *out = 0;
            let region = region::EmbeddedRegion::open_ephemeral(text(name, name_length)?, memory_bytes)?;
            *out = handles::insert(Handle::Database(Arc::new(region::DatabaseHandle(region))))?;
            Ok(())
        })
    }
}

unsafe fn attach_region(
    config: *const u8, config_length: usize, name: *const u8, name_length: usize, memory_bytes: usize,
    properties: *const u8, properties_length: usize,
) -> Result<Arc<region::EmbeddedRegion>> {
    if properties_length > 4096 {
        return Err(invalid("Native system properties exceed 4096 bytes"));
    }
    let properties = unsafe { optional_text(properties, properties_length)? }.unwrap_or("{}");
    unsafe { region::EmbeddedRegion::open(text(config, config_length)?, text(name, name_length)?, memory_bytes, properties) }
}

fn scope_handle(region: &region::EmbeddedRegion) -> Result<u64> {
    let memory = region.memory();
    let value = rtdb_format::ipc::funded::RetainedBytes::new(region.serving_scope_json()?, memory)?;
    handles::insert(Handle::Bytes(Arc::new(handles::NativeBytes { value, memory: Arc::clone(memory) })))
}

unsafe extern "C" fn database_serving_scope(database: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            *out = 0;
            let database = handles::database(database)?;
            let _admitted = database.0.enter()?;
            *out = scope_handle(&database.0)?;
            Ok(())
        })
    }
}

unsafe extern "C" fn retain(handle: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            *out = 0;
            *out = if handle == 1 { 1 } else { handles::insert(handles::get(handle)?)? };
            Ok(())
        })
    }
}

unsafe extern "C" fn release(handle: u64, error: *mut u64) -> i32 {
    unsafe { call(error, || handles::release(handle)) }
}

unsafe extern "C" fn close(handle: u64, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            match handles::get(handle)? {
                Handle::Database(value) => value.0.close()?,
                Handle::Session(value) => value.close()?,
                Handle::Statement(value) => value.close(),
                Handle::Cursor(value) => value.close(),
                Handle::Cancellation(value) => value.token.cancel(),
                Handle::Device(value) => value.close(),
                Handle::Error(_) | Handle::Bytes(_) | Handle::Principal(_) => {
                    return Err(invalid("Immutable values are released, not closed"));
                }
            }
            Ok(())
        })
    }
}

/// Returns a borrowed slice of `rtdb.error.v1.Error` protobuf bytes for an error handle.
unsafe extern "C" fn error_bytes(handle: u64, out: *mut RtdbSlice, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            if handle == 1 {
                let slice = handles::emergency_error_bytes();
                *out = RtdbSlice { data: slice.as_ptr(), length: slice.len() };
            } else {
                let Handle::Error(diagnostic) = handles::get(handle)? else {
                    return Err(invalid("Expected an error handle"));
                };
                let slice = diagnostic.wire.as_ref();
                *out = RtdbSlice { data: slice.as_ptr(), length: slice.len() };
            }
            Ok(())
        })
    }
}

unsafe extern "C" fn read_bytes(handle: u64, out: *mut RtdbSlice, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let Handle::Bytes(bytes) = handles::get(handle)? else {
                return Err(invalid("Expected a byte value handle"));
            };
            let bytes = bytes.value.as_ref();
            *output(out)? = RtdbSlice { data: bytes.as_ptr(), length: bytes.len() };
            Ok(())
        })
    }
}

unsafe extern "C" fn session_open(
    database: u64,
    name: *const u8,
    name_length: usize,
    application_name: *const u8,
    application_name_length: usize,
    authentication: u32,
    user: *const u8,
    user_length: usize,
    secret: *const u8,
    secret_length: usize,
    out: *mut u64,
    error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            *out = 0;
            let database = handles::database(database)?;
            let _admitted = database.0.enter()?;
            let db_name = text(name, name_length)?;
            let app_name = text(application_name, application_name_length)?;
            if db_name.is_empty() {
                return Err(invalid("session_open requires a non-empty database name"));
            }
            if app_name.is_empty() {
                return Err(invalid("session_open requires a non-empty application_name"));
            }
            let principal = auth::authenticate(&database.0, authentication, user, user_length, secret, secret_length)?;
            let session = database.0.server.node().session(database.0.catalog(db_name)?, principal)?;
            *out = handles::insert(Handle::Session(statement::SessionHandle::new(
                Arc::clone(&database.0),
                session,
                db_name,
                app_name,
            )?))?;
            Ok(())
        })
    }
}

/// Applies typed `rtdb.session.v1.Settings` and/or `rtdb.session.v1.TxnCharacteristics` protobuf bytes (Pass N §3.5).
unsafe extern "C" fn session_configure(
    handle: u64,
    operation: u64,
    settings_proto: *const u8,
    settings_length: usize,
    txn_proto: *const u8,
    txn_length: usize,
    error: *mut u64,
) -> i32 {
    use rtdb_plan::AccessMode;
    use rtdb_session::connection::{
        AccessSettings, OptionUpdate, ReadOnlySettings, ReadWriteSettings, TransactionSettings, TransactionStatus,
    };
    use rtdb_session::txn::TxnCharacteristics;

    unsafe {
        call(error, || {
            let session = handles::session(handle)?;
            let _admitted = session.region.enter()?;
            let token = handles::cancellation(operation, &session)?;
            let settings_bytes = bytes(settings_proto, settings_length)?;
            let txn_bytes = bytes(txn_proto, txn_length)?;
            let _budget = session.region.memory().reserve(add(add(settings_bytes.len(), txn_bytes.len())?, 4096)?)?;

            let wire_settings = if settings_bytes.is_empty() && settings_proto.is_null() {
                None
            } else {
                Some(
                    rtdb_wire::session::v1::Settings::decode(settings_bytes)
                        .map_err(|cause| invalid(format!("Malformed rtdb.session.v1.Settings: {cause}")))?,
                )
            };
            let txn_characteristics = if txn_bytes.is_empty() && txn_proto.is_null() {
                None
            } else {
                let wire = rtdb_wire::session::v1::TxnCharacteristics::decode(txn_bytes)
                    .map_err(|cause| invalid(format!("Malformed rtdb.session.v1.TxnCharacteristics: {cause}")))?;
                Some(TxnCharacteristics::try_from(wire)?)
            };

            // Validate against typed session state first so invalid keys or transitions fail atomically.
            let updated_settings = if let Some(ref wire) = wire_settings {
                let mut candidate = session.typed_settings.lock().clone();
                candidate.apply_wire(wire.clone())?;
                if let Some(ref db) = wire.database {
                    let _ = session.region.catalog(db)?;
                }
                Some(candidate)
            } else {
                None
            };

            let target_catalog = wire_settings
                .as_ref()
                .and_then(|s| s.database.as_deref())
                .map(|db| session.region.catalog(db).map(str::to_owned))
                .transpose()?;

            let session_handle = Arc::clone(&session);
            session.region.run(move || async move {
                let mut native = session_handle.state.lock().await;
                token
                    .run_until_cancelled(async {
                        native.state().revalidate().await?;
                        if let Some(wire) = wire_settings {
                            if let Some(catalog) = target_catalog {
                                native.state_mut().set_database(catalog)?;
                            }
                            if let Some(tz) = wire.timezone {
                                let normalized = rtdb_lang::normalize_timezone(&tz)?;
                                native.state_mut().set_timezone(normalized)?;
                            }
                            if !wire.search_path.is_empty() {
                                native.state_mut().set_parameter("search_path", Some(wire.search_path.join(", ")))?;
                            }
                            if let Some(read_only) = wire.default_read_only {
                                let mode = if read_only { AccessMode::ReadOnly } else { AccessMode::ReadWrite };
                                native.state_mut().set_session_characteristics(Some(mode))?;
                            }
                            if let Some(app) = wire.application_name {
                                native.state_mut().set_application_name(app)?;
                            }
                            for (k, v) in wire.user_gucs {
                                native.state_mut().set_parameter(&k, Some(v))?;
                            }
                        }
                        if let Some(characteristics) = txn_characteristics {
                            let mut typed_txn = session_handle.typed_txn.lock();
                            let settings_snapshot = updated_settings
                                .clone()
                                .unwrap_or_else(|| session_handle.typed_settings.lock().clone());
                            if typed_txn.is_idle() {
                                match &characteristics {
                                    TxnCharacteristics::ReadOnly => typed_txn.begin(Some(true), None, &settings_snapshot)?,
                                    TxnCharacteristics::ReadWrite { key } => {
                                        typed_txn.begin(Some(false), key.clone(), &settings_snapshot)?
                                    }
                                }
                            } else {
                                typed_txn.set_transaction_characteristics(characteristics.clone())?;
                            }
                            drop(typed_txn);
                            let tx_settings = match characteristics {
                                TxnCharacteristics::ReadOnly => TransactionSettings {
                                    access: Some(AccessSettings::ReadOnly(ReadOnlySettings::default())),
                                    timezone: OptionUpdate::Unchanged,
                                },
                                TxnCharacteristics::ReadWrite { .. } => TransactionSettings {
                                    access: Some(AccessSettings::ReadWrite(ReadWriteSettings::default())),
                                    timezone: OptionUpdate::Unchanged,
                                },
                            };
                            if native.state().status() == TransactionStatus::Idle {
                                native.state_mut().begin_with(tx_settings)?;
                            } else {
                                native.state_mut().set_transaction(tx_settings)?;
                            }
                        }
                        if let Some(updated) = updated_settings {
                            *session_handle.typed_settings.lock() = updated;
                        }
                        Ok(())
                    })
                    .await
                    .ok_or_else(cancelled)?
            })
        })
    }
}

unsafe extern "C" fn session_driver_info(handle: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            *out = 0;
            let session = handles::session(handle)?;
            let _admitted = session.region.enter()?;
            session.ensure_open()?;
            let info = rtdb_session::metadata::DriverInfo::default();
            let payload = serde_json::json!({
                "server_name": info.server_name,
                "server_version": info.server_version,
                "sql_version": info.sql_version,
                "read_only": info.read_only,
                "identifier_quote": info.identifier_quote,
                "supports_transactions": info.supports_transactions,
                "supports_ddl": info.supports_ddl,
            });
            let encoded = serde_json::to_vec(&payload)
                .map_err(|cause| Anomaly::fault("rtdb.ffi/driver-info", cause.to_string()))?;
            let memory = session.region.memory();
            let value = rtdb_format::ipc::funded::RetainedBytes::new(encoded, memory)?;
            *out = handles::insert(Handle::Bytes(Arc::new(handles::NativeBytes { value, memory: Arc::clone(memory) })))?;
            Ok(())
        })
    }
}

unsafe extern "C" fn operation_new(session: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            *out = 0;
            let session = handles::session(session)?;
            let _admitted = session.region.enter()?;
            if session.cancellation.is_cancelled() {
                return Err(closed());
            }
            let reservation = session.region.memory().reserve(std::mem::size_of::<handles::OperationToken>() + 256)?;
            let token = session.cancellation.child_token();
            *out = handles::insert(Handle::Cancellation(Arc::new(handles::OperationToken {
                token,
                session: Arc::clone(&session),
                _reservation: reservation,
            })))?;
            Ok(())
        })
    }
}

unsafe extern "C" fn cancel(handle: u64, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            match handles::get(handle)? {
                Handle::Cancellation(value) => value.token.cancel(),
                Handle::Cursor(value) => value.token.cancel(),
                _ => return Err(invalid("Expected an operation or cursor handle")),
            }
            Ok(())
        })
    }
}

unsafe extern "C" fn session_action(handle: u64, operation: u64, action: u32, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let session = handles::session(handle)?;
            let _admitted = session.region.enter()?;
            let token = handles::cancellation(operation, &session)?;
            let session_handle = Arc::clone(&session);
            session.region.run(move || async move {
                let mut state = session_handle.state.lock().await;
                token
                    .run_until_cancelled(async {
                        state.state().revalidate().await?;
                        match action {
                            0 => state.state_mut().set_auto_commit(false).await?,
                            1 => state.state_mut().set_auto_commit(true).await?,
                            2 => state.state_mut().begin()?,
                            3 => {
                                state.state_mut().commit().await?;
                                let _ = session_handle.typed_txn.lock().finish();
                            }
                            4 => {
                                state.state_mut().rollback()?;
                                let _ = session_handle.typed_txn.lock().finish();
                            }
                            5 | 6 => {
                                let mode = if action == 5 {
                                    rtdb_session::connection::CommitMode::Sync
                                } else {
                                    rtdb_session::connection::CommitMode::Async
                                };
                                let result = state.state_mut().commit_tx(Some(mode)).await?;
                                let _ = session_handle.typed_txn.lock().finish();
                                if let rtdb_session::connection::CommitResult::Executed(result) = result {
                                    if let Some(error) = result.error() {
                                        return Err(error.clone());
                                    }
                                }
                            }
                            7 => {
                                state.state_mut().rollback_tx()?;
                                let _ = session_handle.typed_txn.lock().finish();
                            }
                            _ => return Err(invalid("Unknown session action")),
                        }
                        Ok(())
                    })
                    .await
                    .ok_or_else(cancelled)?
            })
        })
    }
}

unsafe extern "C" fn session_commit_result(
    handle: u64, operation: u64, asynchronous: u32, out: *mut RtdbCommitResult, error: *mut u64,
) -> i32 {
    use rtdb_session::connection::CommitMode;

    unsafe {
        call(error, || {
            let out = output(out)?;
            *out = RtdbCommitResult::default();
            let mode = match asynchronous {
                0 => CommitMode::Sync,
                1 => CommitMode::Async,
                _ => return Err(invalid("Commit mode must be 0 (sync) or 1 (async)")),
            };
            let session = handles::session(handle)?;
            let _admitted = session.region.enter()?;
            let token = handles::cancellation(operation, &session)?;
            let session_handle = Arc::clone(&session);
            let result = session.region.run(move || async move {
                let mut state = session_handle.state.lock().await;
                let res = token
                    .run_until_cancelled(state.state_mut().commit_tx(Some(mode)))
                    .await
                    .ok_or_else(cancelled)?;
                let _ = session_handle.typed_txn.lock().finish();
                res
            })?;
            *out = result.into();
            Ok(())
        })
    }
}

unsafe extern "C" fn statement_new(
    session: u64, source: *const u8, length: usize, bulk: u32, out: *mut u64, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            *out = 0;
            if bulk > 1 {
                return Err(invalid("Only CREATE_APPEND bulk ingest is supported"));
            }
            let session = handles::session(session)?;
            let _admitted = session.region.enter()?;
            let statement = statement::StatementHandle::new(Arc::clone(&session), text(source, length)?, bulk == 1)?;
            *out = handles::insert(Handle::Statement(statement))?;
            Ok(())
        })
    }
}

unsafe extern "C" fn statement_set_sql(handle: u64, source: *const u8, length: usize, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let statement = handles::statement(handle)?;
            let _admitted = statement.session.region.enter()?;
            statement.replace_source(text(source, length)?, false)
        })
    }
}

unsafe extern "C" fn statement_prepare(handle: u64, operation: u64, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let statement = handles::statement(handle)?;
            let _admitted = statement.session.region.enter()?;
            statement.prepare(&handles::cancellation(operation, &statement.session)?)
        })
    }
}

unsafe extern "C" fn statement_bind(
    handle: u64, array: *mut FFI_ArrowArray, schema: *mut FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            let statement = handles::statement(handle)?;
            let _admitted = statement.session.region.enter()?;
            let rows = arrow::import_arguments(output(array)?, output(schema)?, statement.session.region.memory())?;
            statement.bind(rows)
        })
    }
}

unsafe extern "C" fn statement_bind_retained(
    handle: u64, array: *mut FFI_ArrowArray, schema: *mut FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            let statement = handles::statement(handle)?;
            let _admitted = statement.session.region.enter()?;
            let arguments =
                arrow::import_retained_arguments(output(array)?, output(schema)?, statement.session.region.memory())?;
            statement.bind(arguments)
        })
    }
}

unsafe extern "C" fn statement_schema(
    handle: u64, operation: u64, parameters: u32, out: *mut FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            if out.release.is_some() {
                return Err(invalid("Output Arrow schema is still owned"));
            }
            let statement = handles::statement(handle)?;
            let _admitted = statement.session.region.enter()?;
            let schema = statement.schema(parameters != 0, &handles::cancellation(operation, &statement.session)?)?;
            *out = arrow::export_schema(&schema.schema, statement.session.region.memory())?;
            Ok(())
        })
    }
}

unsafe extern "C" fn statement_schema_with_parameters(
    handle: u64, operation: u64, parameters: *const FFI_ArrowSchema, out: *mut FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            if std::ptr::eq(parameters, out) {
                return Err(invalid("Parameter and output schemas must be distinct"));
            }
            let out = output(out)?;
            if out.release.is_some() {
                return Err(invalid("Output Arrow schema is still owned"));
            }
            let parameters = parameters.as_ref().ok_or_else(|| invalid("Parameter Arrow schema is null"))?;
            let statement = handles::statement(handle)?;
            let _admitted = statement.session.region.enter()?;
            let token = handles::cancellation(operation, &statement.session)?;
            let memory = statement.session.region.memory();
            let types = arrow::read_parameter_types(parameters, memory)?;
            let schema = statement.schema_with_types(false, Some(types), &token)?;
            *out = arrow::export_schema(&schema.schema, memory)?;
            Ok(())
        })
    }
}

unsafe extern "C" fn statement_query(handle: u64, operation: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            *out = 0;
            let statement = handles::statement(handle)?;
            let _admitted = statement.session.region.enter()?;
            *out = handles::insert(Handle::Cursor(
                statement.query(&handles::cancellation(operation, &statement.session)?)?,
            ))?;
            Ok(())
        })
    }
}

unsafe extern "C" fn statement_update(handle: u64, operation: u64, affected: *mut i64, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let out = output(affected)?;
            *out = -1;
            let statement = handles::statement(handle)?;
            let _admitted = statement.session.region.enter()?;
            *out = statement.update(&handles::cancellation(operation, &statement.session)?)?;
            Ok(())
        })
    }
}

unsafe extern "C" fn cursor_schema(handle: u64, out: *mut FFI_ArrowSchema, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            if out.release.is_some() {
                return Err(invalid("Output Arrow schema is still owned"));
            }
            let cursor = handles::cursor(handle)?;
            let _admitted = cursor.region.enter()?;
            *out = arrow::export_schema(cursor.schema(), cursor.region.memory())?;
            Ok(())
        })
    }
}

unsafe extern "C" fn cursor_next(
    handle: u64, out_array: *mut FFI_ArrowArray, out_schema: *mut FFI_ArrowSchema, has_batch: *mut u32, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            let has_batch = output(has_batch)?;
            *has_batch = 0;
            let out_array = output(out_array)?;
            let out_schema = output(out_schema)?;
            if out_array.release.is_some() || out_schema.release.is_some() {
                return Err(invalid("Output Arrow structs are still owned"));
            }
            let cursor = handles::cursor(handle)?;
            let _admitted = cursor.region.enter()?;
            if let Some(batch) = cursor.next()? {
                let (array, schema) =
                    arrow::export_declared_batch(batch, cursor.region.memory()).inspect_err(|_| cursor.consumer_error())?;
                *out_array = array;
                *out_schema = schema;
                *has_batch = 1;
            }
            Ok(())
        })
    }
}

unsafe extern "C" fn cursor_next_array(
    handle: u64, out_array: *mut FFI_ArrowArray, has_batch: *mut u32, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            let has_batch = output(has_batch)?;
            *has_batch = 0;
            let out_array = output(out_array)?;
            if out_array.release.is_some() {
                return Err(invalid("Output Arrow structs are still owned"));
            }
            let cursor = handles::cursor(handle)?;
            let _admitted = cursor.region.enter()?;
            if let Some(batch) = cursor.next()? {
                *out_array =
                    arrow::export_declared_array(batch, cursor.region.memory()).inspect_err(|_| cursor.consumer_error())?;
                *has_batch = 1;
            }
            Ok(())
        })
    }
}

unsafe extern "C" fn cursor_consumer_error(handle: u64, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            handles::cursor(handle)?.consumer_error();
            Ok(())
        })
    }
}

unsafe extern "C" fn memory_used(database: u64, out: *mut usize, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            *output(out)? = handles::database(database)?.0.memory().used_bytes();
            Ok(())
        })
    }
}

unsafe extern "C" fn database_pgwire_port(database: u64, out: *mut i32, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let port = handles::database(database)?.0.server.addresses().pgwire.map_or(-1, |address| i32::from(address.port()));
            *output(out)? = port;
            Ok(())
        })
    }
}

unsafe extern "C" fn database_pgwire_client_host(
    database: u64, out: *mut u8, capacity: usize, length: *mut usize, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            let address = handles::database(database)?.0.server.addresses().pgwire;
            write_client_host(address, out, capacity, length)
        })
    }
}

unsafe fn write_client_host(
    address: Option<std::net::SocketAddr>, out: *mut u8, capacity: usize, length: *mut usize,
) -> Result<()> {
    let length = unsafe { output(length)? };
    let host = address
        .map(|address| if address.ip().is_unspecified() { "localhost".to_owned() } else { address.ip().to_string() })
        .unwrap_or_default();
    if host.len() > capacity {
        return Err(Anomaly::incorrect("rtdb.ffi/buffer-too-small", "Host buffer is too small"));
    }
    if !host.is_empty() {
        if out.is_null() {
            return Err(invalid("Host buffer is null"));
        }
        unsafe { std::ptr::copy_nonoverlapping(host.as_ptr(), out, host.len()) };
    }
    *length = host.len();
    Ok(())
}

unsafe extern "C" fn database_read_only_pgwire_client_host(
    database: u64, out: *mut u8, capacity: usize, length: *mut usize, error: *mut u64,
) -> i32 {
    unsafe {
        call(error, || {
            let database = handles::database(database)?;
            let _admitted = database.0.enter()?;
            write_client_host(database.0.server.addresses().read_only_pgwire, out, capacity, length)
        })
    }
}

unsafe extern "C" fn database_read_only_pgwire_port(database: u64, out: *mut i32, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let database = handles::database(database)?;
            let _admitted = database.0.enter()?;
            *output(out)? =
                database.0.server.addresses().read_only_pgwire.map_or(-1, |address| i32::from(address.port()));
            Ok(())
        })
    }
}

unsafe extern "C" fn database_healthz_port(database: u64, out: *mut i32, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let database = handles::database(database)?;
            let _admitted = database.0.enter()?;
            *output(out)? = database.0.server.addresses().health.map_or(-1, |address| i32::from(address.port()));
            Ok(())
        })
    }
}

unsafe extern "C" fn database_catalog_status(database: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let out = output(out)?;
            *out = 0;
            let database = handles::database(database)?;
            let _admitted = database.0.enter()?;
            let memory = database.0.memory();
            let node = database.0.server.node().clone();
            let snapshot = node.catalog().open_database_map();
            let bound = snapshot.keys().try_fold(4096, |size, name| add(size, add(1024, mul(16, name.len())?)?))?;
            let reservation = memory.reserve(bound)?;
            let applied = database.0.run(move || async move {
                let mut applied = Vec::with_capacity(snapshot.len());
                for (name, attached) in snapshot.iter() {
                    let head = attached
                        .serving()
                        .query()
                        .current_head(node.cancellation())
                        .await?;
                    let cut = head.cut();
                    let key = (cut.basis.position() > 0)
                        .then_some((cut.basis.position(), cut.system_time.0));
                    applied.push((name.clone(), key));
                }
                Ok(applied)
            })?;
            let status: serde_json::Map<String, serde_json::Value> = applied
                .into_iter()
                .map(|(name, key)| {
                    let entry = match key {
                        None => serde_json::Value::Null,
                        Some((tx_id, system_time)) => serde_json::json!([tx_id, system_time]),
                    };
                    (name, serde_json::Value::Array(vec![entry]))
                })
                .collect();
            let encoded = serde_json::to_vec(&serde_json::Value::Object(status))
                .map_err(|cause| Anomaly::fault("rtdb.ffi/catalog-status", cause.to_string()))?;
            let value = rtdb_format::ipc::funded::RetainedBytes::with_reservation(encoded, reservation)?;
            *out = handles::insert(Handle::Bytes(Arc::new(handles::NativeBytes { value, memory: Arc::clone(memory) })))?;
            Ok(())
        })
    }
}

unsafe extern "C" fn database_auth_method(
    database: u64, user: *const u8, user_length: usize, remote: *const u8, remote_length: usize,
    out: *mut u32, error: *mut u64,
) -> i32 {
    use rtdb_auth::Method;

    unsafe {
        call(error, || {
            let database = handles::database(database)?;
            let _admitted = database.0.enter()?;
            let method = database
                .0
                .server
                .authenticator()
                .method_for(optional_text(user, user_length)?, optional_text(remote, remote_length)?);
            *output(out)? = match method {
                None => 0,
                Some(Method::Trust) => 1,
                Some(Method::Password) => 2,
                Some(Method::ClientCredentials) => 3,
                Some(Method::DeviceAuth) => 4,
            };
            Ok(())
        })
    }
}

unsafe extern "C" fn database_flight_sql_port(database: u64, out: *mut i32, error: *mut u64) -> i32 {
    unsafe {
        call(error, || {
            let port = handles::database(database)?
                .0
                .server
                .addresses()
                .flight_sql
                .map_or(-1, |address| i32::from(address.port()));
            *output(out)? = port;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
