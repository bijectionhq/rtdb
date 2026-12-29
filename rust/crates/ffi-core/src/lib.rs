//! Shared implementation of `include/rtdb_embedded.h`, `include/rtdb_sql.h` and `include/rtdb.h`.
//!
//! # Safety
//! This is the contract of every function of the table, and each trusts nothing else about its caller. Until the call
//! returns, an input pointer is null or readable for the length beside it, and an output pointer is null or a
//! writable, aligned slot of its type that no other argument overlaps.
//! Only the release field of an Arrow output must be initialized.
//! Arrow inputs, including the structures transferred by a retained bind, are initialized C Data Interface values.
//! If `statement_bind_retained` takes the Arrow structures, the producer keeps their backing live until release.
//! The host supplies the keystore and its callbacks under the contract of `include/rtdb_types.h`.
//! A null pointer that the call needs is refused.
//! Handles are looked up and never dereferenced.
#![deny(unsafe_code)]
#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod arrow;
#[cfg(feature = "ephemeral")]
mod calls;
mod durable;
#[cfg(feature = "sql")]
mod directory_sql;
pub(crate) mod errors;
mod fault;
mod handles;
#[cfg(feature = "ephemeral")]
mod held;
mod keystore;
#[cfg(feature = "ephemeral")]
mod region;
#[cfg(feature = "ephemeral")]
mod sql;
#[cfg(feature = "ephemeral")]
mod statement;

/// The messages of `include/rtdb.proto`.
pub(crate) mod wire {
    #![allow(clippy::all, dead_code, reason = "generated")]
    include!(concat!(env!("OUT_DIR"), "/rtdb.embedded.v1.rs"));
}

use std::{mem::MaybeUninit, panic::{AssertUnwindSafe, catch_unwind}, sync::Arc};
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use prost::Message;
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::{ending::WriteState, error::{Anomaly, Result}};
use fault::{Answer, Fault, Standing};
use handles::{AnyCursor, Handle, Handles};
pub use keystore::{RtdbKey, RtdbKeystore};

#[repr(C)]
#[derive(Clone, Copy)]
pub struct RtdbSlice {
    pub data: *const u8,
    pub length: usize,
}

/// The directory-only table of `include/rtdb_embedded.h`.
#[repr(C)]
pub struct RtdbEmbeddedAbi {
    pub major: u32,
    pub size: usize,

    pub retain: unsafe extern "C" fn(handle: u64, out: *mut u64, error: *mut u64) -> i32,
    pub release: unsafe extern "C" fn(handle: u64, error: *mut u64) -> i32,
    pub close: unsafe extern "C" fn(handle: u64, error: *mut u64) -> i32,
    pub cancel: unsafe extern "C" fn(handle: u64, error: *mut u64) -> i32,
    pub bytes: unsafe extern "C" fn(handle: u64, out: *mut RtdbSlice, error: *mut u64) -> i32,
    pub error_bytes: unsafe extern "C" fn(handle: u64, out: *mut RtdbSlice, error: *mut u64) -> i32,

    pub database_open: unsafe extern "C" fn(
        config: RtdbSlice, keystore: *const RtdbKeystore, memory_bytes: usize, out: *mut u64, error: *mut u64,
    ) -> i32,
    pub database_status: unsafe extern "C" fn(database: u64, out: *mut u64, error: *mut u64) -> i32,
    pub database_drive: unsafe extern "C" fn(database: u64, request: RtdbSlice, out: *mut u64, error: *mut u64) -> i32,

    pub write_open: unsafe extern "C" fn(database: u64, request: RtdbSlice, out: *mut u64, error: *mut u64) -> i32,
    pub write_change: unsafe extern "C" fn(write: u64, change: RtdbSlice, error: *mut u64) -> i32,
    pub write_rows: unsafe extern "C" fn(
        write: u64, table: RtdbSlice, array: *const FFI_ArrowArray, schema: *const FFI_ArrowSchema, error: *mut u64,
    ) -> i32,
    pub write_commit: unsafe extern "C" fn(write: u64, receipt: *mut u64, error: *mut u64) -> i32,
    pub commit_settle: unsafe extern "C" fn(write: u64, receipt: *mut u64, error: *mut u64) -> i32,

    pub database_query: unsafe extern "C" fn(database: u64, request: RtdbSlice, out: *mut u64, error: *mut u64) -> i32,
    pub cursor_schema: unsafe extern "C" fn(cursor: u64, out: *mut FFI_ArrowSchema, error: *mut u64) -> i32,
    pub cursor_next: unsafe extern "C" fn(
        cursor: u64, array: *mut FFI_ArrowArray, schema: *mut FFI_ArrowSchema, has_batch: *mut u32, error: *mut u64,
    ) -> i32,
    pub cursor_next_array: unsafe extern "C" fn(cursor: u64, array: *mut FFI_ArrowArray, has_batch: *mut u32, error: *mut u64) -> i32,
    pub cursor_consumer_error: unsafe extern "C" fn(cursor: u64, error: *mut u64) -> i32,
}

// The table type selects the registry, even when Cargo builds all three tables together.
trait Library { const HANDLES: &'static Handles; }
impl Library for RtdbEmbeddedAbi { const HANDLES: &'static Handles = &handles::DIRECTORY; }
#[cfg(feature = "sql")]
impl Library for RtdbSqlAbi { const HANDLES: &'static Handles = &handles::SQL; }
#[cfg(feature = "ephemeral")]
impl Library for RtdbAbi { const HANDLES: &'static Handles = &handles::EPHEMERAL; }

const fn directory_table<L: Library>() -> RtdbEmbeddedAbi {
    RtdbEmbeddedAbi {
        major: 1,
        size: std::mem::size_of::<RtdbEmbeddedAbi>(),
        retain: retain::<L>,
        release: release::<L>,
        close: close::<L>,
        cancel: cancel::<L>,
        bytes: read_bytes::<L>,
        error_bytes: error_bytes::<L>,
        database_open: database_open::<L>,
        database_status: database_status::<L>,
        database_drive: database_drive::<L>,
        write_open: write_open::<L>,
        write_change: write_change::<L>,
        write_rows: write_rows::<L>,
        write_commit: write_commit::<L>,
        commit_settle: commit_settle::<L>,
        database_query: database_query::<L>,
        cursor_schema: cursor_schema::<L>,
        cursor_next: cursor_next::<L>,
        cursor_next_array: cursor_next_array::<L>,
        cursor_consumer_error: cursor_consumer_error::<L>,
    }
}

static EMBEDDED: RtdbEmbeddedAbi = directory_table::<RtdbEmbeddedAbi>();

pub fn embedded_abi() -> *const RtdbEmbeddedAbi { &EMBEDDED }

/// Directory handles and SQL reads share one registry and one cursor contract.
#[cfg(feature = "sql")]
#[repr(C)]
pub struct RtdbSqlAbi {
    pub major: u32,
    pub size: usize,
    pub directory: &'static RtdbEmbeddedAbi,
    pub query: unsafe extern "C" fn(database: u64, source: RtdbSlice, out: *mut u64, error: *mut u64) -> i32,
}

#[cfg(feature = "sql")]
pub fn sql_abi() -> &'static RtdbSqlAbi {
    static DIRECTORY: RtdbEmbeddedAbi = directory_table::<RtdbSqlAbi>();
    static TABLE: RtdbSqlAbi = RtdbSqlAbi {
        major: 1,
        size: std::mem::size_of::<RtdbSqlAbi>(),
        directory: &DIRECTORY,
        query: directory_query,
    };
    &TABLE
}

#[cfg(feature = "sql")]
#[allow(unsafe_code)]
unsafe extern "C" fn directory_query(database: u64, source: RtdbSlice, out: *mut u64, error: *mut u64) -> i32 {
    // SAFETY: the caller supplies the input span and output slots under the table contract.
    unsafe {
        call::<RtdbSqlAbi>(error, |handles| {
            let out = output(out)?.write(0);
            let durable = handles.durable(database)?;
            let query = directory_sql::parse(bytes(source).and_then(text)?, durable.memory())?;
            let cursor = durable::TypedCursor::read(durable, query, None)?;
            *out = handles.insert(Handle::TypedCursor(cursor))?;
            Ok(())
        })
    }
}

/// The function table of major 8, in the order of `include/rtdb.h`. Every entry is there, and any change is a new major.
#[repr(C)]
#[cfg(feature = "ephemeral")]
pub struct RtdbAbi {
    pub major: u32,
    pub size: usize,

    pub retain: unsafe extern "C" fn(handle: u64, out: *mut u64, error: *mut u64) -> i32,
    pub release: unsafe extern "C" fn(handle: u64, error: *mut u64) -> i32,
    pub close: unsafe extern "C" fn(handle: u64, error: *mut u64) -> i32,
    pub cancel: unsafe extern "C" fn(handle: u64, error: *mut u64) -> i32,
    pub bytes: unsafe extern "C" fn(handle: u64, out: *mut RtdbSlice, error: *mut u64) -> i32,
    pub error_bytes: unsafe extern "C" fn(handle: u64, out: *mut RtdbSlice, error: *mut u64) -> i32,

    pub database_open: unsafe extern "C" fn(
        config: RtdbSlice, keystore: *const RtdbKeystore, memory_bytes: usize, out: *mut u64, error: *mut u64,
    ) -> i32,
    pub database_open_ephemeral: unsafe extern "C" fn(name: RtdbSlice, memory_bytes: usize, out: *mut u64, error: *mut u64) -> i32,
    pub database_status: unsafe extern "C" fn(database: u64, out: *mut u64, error: *mut u64) -> i32,
    pub database_drive: unsafe extern "C" fn(database: u64, request: RtdbSlice, out: *mut u64, error: *mut u64) -> i32,

    pub write_open: unsafe extern "C" fn(database: u64, request: RtdbSlice, out: *mut u64, error: *mut u64) -> i32,
    pub write_change: unsafe extern "C" fn(write: u64, change: RtdbSlice, error: *mut u64) -> i32,
    pub write_rows: unsafe extern "C" fn(
        write: u64, table: RtdbSlice, array: *const FFI_ArrowArray, schema: *const FFI_ArrowSchema, error: *mut u64,
    ) -> i32,
    pub write_commit: unsafe extern "C" fn(write: u64, receipt: *mut u64, error: *mut u64) -> i32,
    pub commit_settle: unsafe extern "C" fn(write: u64, receipt: *mut u64, error: *mut u64) -> i32,

    pub database_query: unsafe extern "C" fn(database: u64, request: RtdbSlice, out: *mut u64, error: *mut u64) -> i32,
    pub cursor_schema: unsafe extern "C" fn(cursor: u64, out: *mut FFI_ArrowSchema, error: *mut u64) -> i32,
    pub cursor_next: unsafe extern "C" fn(
        cursor: u64, array: *mut FFI_ArrowArray, schema: *mut FFI_ArrowSchema, has_batch: *mut u32, error: *mut u64,
    ) -> i32,
    pub cursor_next_array: unsafe extern "C" fn(cursor: u64, array: *mut FFI_ArrowArray, has_batch: *mut u32, error: *mut u64) -> i32,
    pub cursor_consumer_error: unsafe extern "C" fn(cursor: u64, error: *mut u64) -> i32,

    pub session_open: unsafe extern "C" fn(
        database: u64, name: RtdbSlice, application_name: RtdbSlice, out: *mut u64, error: *mut u64,
    ) -> i32,
    pub session_configure: unsafe extern "C" fn(
        session: u64, operation: u64, settings: RtdbSlice, characteristics: RtdbSlice, error: *mut u64,
    ) -> i32,
    pub session_action: unsafe extern "C" fn(session: u64, operation: u64, action: u32, error: *mut u64) -> i32,
    pub session_commit_result: unsafe extern "C" fn(
        session: u64, operation: u64, asynchronous: u32, out: *mut u64, error: *mut u64,
    ) -> i32,
    pub session_driver_info: unsafe extern "C" fn(session: u64, out: *mut u64, error: *mut u64) -> i32,
    pub operation_new: unsafe extern "C" fn(session: u64, out: *mut u64, error: *mut u64) -> i32,

    pub statement_new: unsafe extern "C" fn(session: u64, source: RtdbSlice, bulk: u32, out: *mut u64, error: *mut u64) -> i32,
    pub statement_set_sql: unsafe extern "C" fn(statement: u64, source: RtdbSlice, error: *mut u64) -> i32,
    pub statement_prepare: unsafe extern "C" fn(statement: u64, operation: u64, error: *mut u64) -> i32,
    pub statement_bind: unsafe extern "C" fn(
        statement: u64, array: *const FFI_ArrowArray, schema: *const FFI_ArrowSchema, error: *mut u64,
    ) -> i32,
    pub statement_bind_retained: unsafe extern "C" fn(
        statement: u64, array: *mut FFI_ArrowArray, schema: *mut FFI_ArrowSchema, error: *mut u64,
    ) -> i32,
    pub statement_schema: unsafe extern "C" fn(
        statement: u64, operation: u64, parameters: u32, out: *mut FFI_ArrowSchema, error: *mut u64,
    ) -> i32,
    pub statement_schema_with_parameters: unsafe extern "C" fn(
        statement: u64, operation: u64, parameters: *const FFI_ArrowSchema, out: *mut FFI_ArrowSchema, error: *mut u64,
    ) -> i32,
    pub statement_query: unsafe extern "C" fn(statement: u64, operation: u64, out: *mut u64, error: *mut u64) -> i32,
    pub statement_update: unsafe extern "C" fn(statement: u64, operation: u64, affected: *mut i64, error: *mut u64) -> i32,
}

#[cfg(feature = "ephemeral")]
static ABI: RtdbAbi = RtdbAbi {
    major: 8,
    size: std::mem::size_of::<RtdbAbi>(),
    retain: retain::<RtdbAbi>,
    release: release::<RtdbAbi>,
    close: close::<RtdbAbi>,
    cancel: cancel::<RtdbAbi>,
    bytes: read_bytes::<RtdbAbi>,
    error_bytes: error_bytes::<RtdbAbi>,
    database_open: database_open::<RtdbAbi>,
    database_open_ephemeral,
    database_status: database_status::<RtdbAbi>,
    database_drive: database_drive::<RtdbAbi>,
    write_open: write_open::<RtdbAbi>,
    write_change: write_change::<RtdbAbi>,
    write_rows: write_rows::<RtdbAbi>,
    write_commit: write_commit::<RtdbAbi>,
    commit_settle: commit_settle::<RtdbAbi>,
    database_query: database_query::<RtdbAbi>,
    cursor_schema: cursor_schema::<RtdbAbi>,
    cursor_next: cursor_next::<RtdbAbi>,
    cursor_next_array: cursor_next_array::<RtdbAbi>,
    cursor_consumer_error: cursor_consumer_error::<RtdbAbi>,
    session_open: sql::session_open,
    session_configure: sql::session_configure,
    session_action: sql::session_action,
    session_commit_result: sql::session_commit_result,
    session_driver_info: sql::session_driver_info,
    operation_new: sql::operation_new,
    statement_new: sql::statement_new,
    statement_set_sql: sql::statement_set_sql,
    statement_prepare: sql::statement_prepare,
    statement_bind: sql::statement_bind,
    statement_bind_retained: sql::statement_bind_retained,
    statement_schema: sql::statement_schema,
    statement_schema_with_parameters: sql::statement_schema_with_parameters,
    statement_query: sql::statement_query,
    statement_update: sql::statement_update,
};

#[cfg(feature = "ephemeral")]
pub fn ephemeral_abi() -> *const RtdbAbi {
    &ABI
}

pub(crate) fn keep_memory_out_of_dumps() -> Result<()> {
    rtdb_effects::core_dumps::disable()
        .map_err(|error| Anomaly::from_code(crate::errors::RUNTIME, format!("Core dumps cannot be turned off: {error}")))
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_ARGUMENT, message)
}
fn closed() -> Anomaly {
    Anomaly::from_code(crate::errors::CLOSED, "The native resource is closed")
}
fn cancelled() -> Anomaly {
    Anomaly::from_code(crate::errors::INTERRUPTED, "Operation was cancelled")
}
/// The end of a cancelled operation whose write stood at `write`.
fn cancelled_at(write: WriteState) -> Anomaly {
    cancelled().with_write(write)
}
fn add(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right).ok_or_else(|| invalid("Allocation size exceeds usize"))
}
fn mul(left: usize, right: usize) -> Result<usize> {
    left.checked_mul(right).ok_or_else(|| invalid("Allocation size exceeds usize"))
}

/// # Safety
/// The pointer is null or an output of the table's contract, and the reference does not outlive the call.
#[allow(unsafe_code)]
unsafe fn output<'a, T>(pointer: *mut T) -> Result<&'a mut MaybeUninit<T>> {
    if !pointer.is_aligned() { return Err(invalid("Output pointer is not aligned")); }
    // SAFETY: the caller lends exclusive storage for T. MaybeUninit has its layout and accepts unwritten bytes.
    unsafe { pointer.cast::<MaybeUninit<T>>().as_mut() }.ok_or_else(|| invalid("Output pointer is null"))
}
/// # Safety
/// The pointer is null or a structure that the caller lends for the call, and the reference does not outlive that.
#[allow(unsafe_code)]
unsafe fn input<'a, T>(pointer: *const T) -> Result<&'a T> {
    if !pointer.is_aligned() { return Err(invalid("Input pointer is not aligned")); }
    // SAFETY: the caller's contract, and the pointer is aligned. Null gives no reference.
    unsafe { pointer.as_ref() }.ok_or_else(|| invalid("Input pointer is null"))
}
/// # Safety
/// The span is an input of the table's contract, and the slice does not outlive the call.
#[allow(unsafe_code)]
unsafe fn bytes<'a>(span: RtdbSlice) -> Result<&'a [u8]> {
    if span.length == 0 {
        return Ok(&[]);
    }
    if span.data.is_null() || span.length > isize::MAX as usize {
        return Err(invalid("Input pointer or length is invalid"));
    }
    // SAFETY: the caller's contract. The pointer is not null and the length was checked.
    Ok(unsafe { std::slice::from_raw_parts(span.data, span.length) })
}
fn text(input: &[u8]) -> Result<&str> {
    std::str::from_utf8(input).map_err(|_| invalid("Text input is not UTF-8"))
}

#[cfg(test)]
#[test]
fn text_borrows_the_whole_span_and_rejects_truncated_utf8() {
    let input = "a\0é".as_bytes();
    let decoded = text(input).unwrap();
    assert_eq!(decoded, "a\0é");
    assert_eq!(decoded.as_ptr(), input.as_ptr());
    assert!(text(b"a\xc3").is_err());
}
/// Runs one slot. An `error` that is null or not aligned only loses the reason: the status is the same.
///
/// # Safety
/// The pointer is null or an output of the table's contract.
#[allow(unsafe_code)]
unsafe fn call<L: Library>(error: *mut u64, work: impl FnOnce(&'static Handles) -> Answer<()>) -> i32 {
    let answer = catch_unwind(AssertUnwindSafe(|| {
        keystore::refuse_reentry()?;
        work(L::HANDLES)
    })).unwrap_or_else(|_| Err(Fault::failed(errors::PANIC, "A native call panicked")));
    // SAFETY: a non-null aligned slot is exclusively writable, but may be uninitialized.
    let error = if error.is_aligned() { unsafe { error.cast::<MaybeUninit<u64>>().as_mut() } } else { None };
    let (status, reason) = match answer {
        Ok(()) => (0, 0),
        Err(fault) => {
            let status = fault.status as i32;
            let kept = error.is_some().then(|| catch_unwind(AssertUnwindSafe(|| L::HANDLES.diagnostic(fault))).unwrap_or(1));
            (status, kept.unwrap_or(0))
        }
    };
    if let Some(error) = error { error.write(reason); }
    status
}

/// Gives a message as a byte value.
fn message(handles: &'static Handles, value: &impl Message, memory: &Arc<MemoryBudget>, standing: &Arc<Standing>) -> Answer<u64> {
    let value = rtdb_ipc::funded::RetainedBytes::new(value.encode_to_vec(), memory)?;
    let value = handles::NativeBytes { value, memory: Arc::clone(memory), standing: Arc::clone(standing) };
    Ok(handles.insert(Handle::Bytes(Arc::new(value)))?)
}

#[allow(unsafe_code)]
unsafe extern "C" fn retain<L: Library>(handle: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let out = output(out)?.write(0);
            *out = if handle == 1 { 1 } else { handles.insert(handles.get(handle)?)? };
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn release<L: Library>(handle: u64, error: *mut u64) -> i32 {
    unsafe { call::<L>(error, |handles| handles.release(handle)) }
}

#[allow(unsafe_code)]
unsafe extern "C" fn close<L: Library>(handle: u64, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            match handles.any(handle)? {
                #[cfg(feature = "ephemeral")]
                Handle::Database(value) => value.0.close()?,
                Handle::Durable(value) => value.0.close(),
                #[cfg(feature = "ephemeral")]
                Handle::Session(value) => value.close(),
                #[cfg(feature = "ephemeral")]
                Handle::Statement(value) => value.close(),
                #[cfg(feature = "ephemeral")]
                Handle::Cursor(value) => value.close(),
                Handle::TypedCursor(value) => value.close(),
                Handle::Write(value) => value.close(),
                #[cfg(feature = "ephemeral")]
                Handle::Cancellation(value) => value.token.cancel(),
                Handle::Error(_) | Handle::Bytes(_) => {
                    return Err(Fault::refused(errors::WRONG_HANDLE, "Immutable values are released, not closed"));
                }
            }
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn cancel<L: Library>(handle: u64, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            match handles.get(handle)? {
                #[cfg(feature = "ephemeral")]
                Handle::Database(value) => value.0.calls().cancel_all(),
                #[cfg(feature = "ephemeral")]
                Handle::Session(value) => value.region.calls().cancel_of_session(&value),
                #[cfg(feature = "ephemeral")]
                Handle::Statement(value) => value.session.region.calls().cancel_of_statement(&value),
                #[cfg(feature = "ephemeral")]
                Handle::Cancellation(value) => value.token.cancel(),
                #[cfg(feature = "ephemeral")]
                Handle::Cursor(value) => value.close(),
                Handle::TypedCursor(value) => value.close(),
                // Their calls wait for nothing but the disk, and an append that has left cannot be taken back.
                Handle::Durable(_) | Handle::Write(_) => {}
                Handle::Error(_) | Handle::Bytes(_) => {
                    return Err(Fault::refused(errors::WRONG_HANDLE, "No call waits on an immutable value"));
                }
            }
            Ok(())
        })
    }
}

/// Lends the bytes of an error, which are an `rtdb.embedded.v1.Error`.
#[allow(unsafe_code)]
unsafe extern "C" fn error_bytes<L: Library>(handle: u64, out: *mut RtdbSlice, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let out = output(out)?.write(RtdbSlice { data: std::ptr::null(), length: 0 });
            if handle == 1 {
                let slice = handles::emergency_error_bytes();
                *out = RtdbSlice { data: slice.as_ptr(), length: slice.len() };
            } else {
                let Handle::Error(diagnostic) = handles.any(handle)? else {
                    return Err(Fault::refused(errors::WRONG_HANDLE, "Expected an error handle"));
                };
                let slice = diagnostic.wire.as_ref();
                *out = RtdbSlice { data: slice.as_ptr(), length: slice.len() };
            }
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn read_bytes<L: Library>(handle: u64, out: *mut RtdbSlice, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let out = output(out)?.write(RtdbSlice { data: std::ptr::null(), length: 0 });
            let Handle::Bytes(bytes) = handles.get(handle)? else {
                return Err(Fault::refused(errors::WRONG_HANDLE, "Expected a byte value handle"));
            };
            let bytes = bytes.value.as_ref();
            *out = RtdbSlice { data: bytes.as_ptr(), length: bytes.len() };
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn database_open<L: Library>(
    config: RtdbSlice, keystore: *const RtdbKeystore, memory_bytes: usize, out: *mut u64, error: *mut u64,
) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            // First, so that every later refusal releases the keystore.
            let keys = keystore::Bridge::adopt(keystore)?;
            let out = output(out)?.write(0);
            let config = wire::OpenConfig::decode(bytes(config)?).map_err(|cause| invalid(format!("Malformed OpenConfig: {cause}")))?;
            *out = durable::Durable::open(handles, &config, keys, memory_bytes)?;
            Ok(())
        })
    }
}

#[cfg(feature = "ephemeral")]
#[allow(unsafe_code)]
unsafe extern "C" fn database_open_ephemeral(name: RtdbSlice, memory_bytes: usize, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call::<RtdbAbi>(error, |handles| {
            let out = output(out)?.write(0);
            let region = region::EmbeddedRegion::open_ephemeral(bytes(name).and_then(text)?, memory_bytes)?;
            *out = handles.insert(Handle::Database(Arc::new(region::DatabaseHandle(region))))?;
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn database_status<L: Library>(database: u64, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let out = output(out)?.write(0);
            *out = match handles.get(database)? {
                #[cfg(feature = "ephemeral")]
                Handle::Database(value) => {
                    let region = &value.0;
                    message(handles, &region.reads(|| Ok(region.status()?))?, region.memory(), region.standing())?
                }
                Handle::Durable(value) => message(handles, &value.0.status()?, value.0.memory(), value.0.standing())?,
                _ => return Err(Fault::refused(errors::WRONG_HANDLE, "Expected a database")),
            };
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn database_drive<L: Library>(database: u64, request: RtdbSlice, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let out = output(out)?.write(0);
            let database = handles.durable(database)?;
            let request = wire::DriveRequest::decode(bytes(request)?).map_err(|cause| invalid(format!("Malformed DriveRequest: {cause}")))?;
            *out = database.drive(&request)?;
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn write_open<L: Library>(database: u64, request: RtdbSlice, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let out = output(out)?.write(0);
            *out = handles.insert(Handle::Write(durable::Write::open(handles.durable(database)?, bytes(request)?)?))?;
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn write_change<L: Library>(write: u64, change: RtdbSlice, error: *mut u64) -> i32 {
    unsafe { call::<L>(error, |handles| handles.write(write)?.change(bytes(change)?)) }
}

#[allow(unsafe_code)]
unsafe extern "C" fn write_rows<L: Library>(
    write: u64, table: RtdbSlice, array: *const FFI_ArrowArray, schema: *const FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let write = handles.write(write)?;
            let rows = arrow::import_rows(input(array)?, input(schema)?, write.durable().memory())?;
            write.rows(bytes(table).and_then(text)?, &rows.schema, rows.rows)
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn write_commit<L: Library>(write: u64, receipt: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let receipt = output(receipt)?.write(0);
            *receipt = handles.write(write)?.commit()?;
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn commit_settle<L: Library>(write: u64, receipt: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let receipt = output(receipt)?.write(0);
            *receipt = handles.write(write)?.settle()?;
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn database_query<L: Library>(database: u64, request: RtdbSlice, out: *mut u64, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let out = output(out)?.write(0);
            *out = handles.insert(Handle::TypedCursor(durable::TypedCursor::open(handles.durable(database)?, bytes(request)?)?))?;
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn cursor_schema<L: Library>(cursor: u64, out: *mut FFI_ArrowSchema, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let out = output(out)?;
            if arrow::schema_owned(out) { return Err(invalid("Output Arrow schema is still owned").into()); }
            match handles.any_cursor(cursor)? {
                #[cfg(feature = "ephemeral")]
                AnyCursor::Sql(cursor) => cursor.region.reads(|| {
                    Ok(cursor.deliver_schema(|schema| arrow::export_schema(schema, cursor.region.memory()), |schema| { out.write(schema); })?)
                }),
                AnyCursor::Typed(cursor) => {
                    out.write(arrow::export_schema(cursor.schema()?, cursor.durable().memory())?);
                    Ok(())
                }
            }
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn cursor_next<L: Library>(
    cursor: u64, array: *mut FFI_ArrowArray, schema: *mut FFI_ArrowSchema, has_batch: *mut u32, error: *mut u64,
) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let has_batch = output(has_batch)?.write(0);
            let out_array = output(array)?;
            let out_schema = output(schema)?;
            if arrow::array_owned(out_array) || arrow::schema_owned(out_schema) {
                return Err(invalid("Output Arrow structs are still owned").into());
            }
            let mut accept = |(array, schema)| {
                out_array.write(array);
                out_schema.write(schema);
                *has_batch = 1;
            };
            match handles.any_cursor(cursor)? {
                #[cfg(feature = "ephemeral")]
                AnyCursor::Sql(cursor) => cursor.region.reads(|| {
                    cursor.deliver(|batch| arrow::export_declared_batch(batch, cursor.region.memory()), accept)?;
                    Ok(())
                }),
                AnyCursor::Typed(cursor) => {
                    if let Some(given) = cursor.deliver(|batch| arrow::export_batch(batch, cursor.durable().memory()))? { accept(given); }
                    Ok(())
                }
            }
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn cursor_next_array<L: Library>(cursor: u64, array: *mut FFI_ArrowArray, has_batch: *mut u32, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            let has_batch = output(has_batch)?.write(0);
            let out_array = output(array)?;
            if arrow::array_owned(out_array) {
                return Err(invalid("Output Arrow structs are still owned").into());
            }
            let mut accept = |array| {
                out_array.write(array);
                *has_batch = 1;
            };
            match handles.any_cursor(cursor)? {
                #[cfg(feature = "ephemeral")]
                AnyCursor::Sql(cursor) => cursor.region.reads(|| {
                    cursor.deliver(|batch| arrow::export_declared_array(batch, cursor.region.memory()), accept)?;
                    Ok(())
                }),
                AnyCursor::Typed(cursor) => {
                    let given = cursor.deliver(|batch| Ok(arrow::export_batch(batch, cursor.durable().memory())?.0))?;
                    if let Some(array) = given { accept(array); }
                    Ok(())
                }
            }
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn cursor_consumer_error<L: Library>(cursor: u64, error: *mut u64) -> i32 {
    unsafe {
        call::<L>(error, |handles| {
            match handles.any_cursor(cursor)? {
                #[cfg(feature = "ephemeral")]
                AnyCursor::Sql(cursor) => cursor.consumer_error(),
                AnyCursor::Typed(cursor) => cursor.consumer_error(),
            }
            Ok(())
        })
    }
}

#[cfg(test)]
#[cfg(feature = "ephemeral")]
#[allow(unsafe_code)]
mod tests;
