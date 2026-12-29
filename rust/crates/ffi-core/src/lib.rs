//! Shared implementation of `include/rtdb_embedded.h`, `include/rtdb_sql.h` and `include/rtdb.h`.
//!
//! # Safety
//! This is the contract of every function of the table, and each trusts nothing else about its caller. Until the call
//! returns, an input pointer is null or readable for the length beside it, and an output pointer is null or a
//! writable, aligned slot of its type that no other argument overlaps.
//! Only the release field of an Arrow output must be initialized.
//! Arrow inputs, including the structures transferred by a retained bind, are initialized C Data Interface values.
//! For `statement_bind_retained` the caller lends both initialized headers exclusively in distinct writable slots.
//! If the call takes the structures, the producer keeps their backing live and immutable until release.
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
mod slots;
#[cfg(feature = "ephemeral")]
mod sql;
#[cfg(feature = "ephemeral")]
mod statement;

/// The messages of `include/rtdb.proto`.
pub(crate) mod wire {
    #![allow(clippy::all, dead_code, reason = "generated")]
    include!(concat!(env!("OUT_DIR"), "/rtdb.embedded.v1.rs"));
}

use std::{mem::MaybeUninit, sync::Arc};
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use prost::Message;
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::{ending::WriteState, error::{Anomaly, Result}};
use fault::{Answer, Standing};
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
        retain: handle_result::<L, slots::Retain, _>,
        release: handle_action::<L, slots::Release>,
        close: handle_action::<L, slots::Close>,
        cancel: handle_action::<L, slots::Cancel>,
        bytes: handle_result::<L, slots::ReadBytes, _>,
        error_bytes: handle_result::<L, slots::ErrorBytes, _>,
        database_open: database_open::<L>,
        database_status: handle_result::<L, slots::DatabaseStatus, _>,
        database_drive: database_request::<L, slots::Drive>,
        write_open: database_request::<L, slots::OpenWrite>,
        write_change: input_action::<L, slots::WriteChange>,
        write_rows: write_rows::<L>,
        write_commit: handle_result::<L, slots::WriteCommit, _>,
        commit_settle: handle_result::<L, slots::CommitSettle, _>,
        database_query: database_request::<L, slots::Query>,
        cursor_schema: handle_result::<L, slots::CursorSchema, _>,
        cursor_next: cursor_next::<L>,
        cursor_next_array: cursor_next_array::<L>,
        cursor_consumer_error: handle_action::<L, slots::CursorConsumerError>,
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
        query: database_request::<RtdbSqlAbi, slots::SqlQuery>,
    };
    &TABLE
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
    retain: handle_result::<RtdbAbi, slots::Retain, _>,
    release: handle_action::<RtdbAbi, slots::Release>,
    close: handle_action::<RtdbAbi, slots::Close>,
    cancel: handle_action::<RtdbAbi, slots::Cancel>,
    bytes: handle_result::<RtdbAbi, slots::ReadBytes, _>,
    error_bytes: handle_result::<RtdbAbi, slots::ErrorBytes, _>,
    database_open: database_open::<RtdbAbi>,
    database_open_ephemeral: database_request::<RtdbAbi, slots::OpenEphemeral>,
    database_status: handle_result::<RtdbAbi, slots::DatabaseStatus, _>,
    database_drive: database_request::<RtdbAbi, slots::Drive>,
    write_open: database_request::<RtdbAbi, slots::OpenWrite>,
    write_change: input_action::<RtdbAbi, slots::WriteChange>,
    write_rows: write_rows::<RtdbAbi>,
    write_commit: handle_result::<RtdbAbi, slots::WriteCommit, _>,
    commit_settle: handle_result::<RtdbAbi, slots::CommitSettle, _>,
    database_query: database_request::<RtdbAbi, slots::Query>,
    cursor_schema: handle_result::<RtdbAbi, slots::CursorSchema, _>,
    cursor_next: cursor_next::<RtdbAbi>,
    cursor_next_array: cursor_next_array::<RtdbAbi>,
    cursor_consumer_error: handle_action::<RtdbAbi, slots::CursorConsumerError>,
    session_open: sql::handle_request::<RtdbSlice, RtdbSlice>,
    session_configure: sql::operation_inputs::<RtdbSlice, RtdbSlice>,
    session_action: sql::operation_request::<u32>,
    session_commit_result: sql::handle_request::<u64, u32>,
    session_driver_info: handle_result::<RtdbAbi, sql::DriverInfo, _>,
    operation_new: handle_result::<RtdbAbi, sql::NewOperation, _>,
    statement_new: sql::handle_request::<RtdbSlice, u32>,
    statement_set_sql: input_action::<RtdbAbi, slots::SetSql>,
    statement_prepare: input_action::<RtdbAbi, slots::Prepare>,
    statement_bind: sql::statement_bind::<*const FFI_ArrowArray, *const FFI_ArrowSchema>,
    statement_bind_retained: sql::statement_bind::<*mut FFI_ArrowArray, *mut FFI_ArrowSchema>,
    statement_schema: sql::operation_inputs::<u32, *mut FFI_ArrowSchema>,
    statement_schema_with_parameters: sql::operation_inputs::<*const FFI_ArrowSchema, *mut FFI_ArrowSchema>,
    statement_query: sql::operation_request::<*mut u64>,
    statement_update: sql::operation_request::<*mut i64>,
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

mod boundary {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use super::{Answer, Handles, Library, MaybeUninit, Result, RtdbSlice, errors, fault::Fault, invalid, keystore};

    /// The slot callback must work for any lifetime chosen by `call`.
    /// Its borrows of caller storage therefore cannot escape into the static registry.
    #[derive(Clone, Copy)]
    pub(super) struct CallScope<'call>(std::marker::PhantomData<&'call ()>);

    /// An exclusive table output. For Arrow headers only the release field
    /// is known to be initialized. Giving up the slot consumes that guarantee.
    pub(super) struct Output<'call, T>(&'call mut MaybeUninit<T>);

    impl<'call, T> Output<'call, T> {
        pub(super) fn as_ptr(&self) -> *const T { self.0.as_ptr() }
        pub(super) fn into_slot(self) -> &'call mut MaybeUninit<T> { self.0 }
        pub(super) fn write(self, value: T) -> &'call mut T { self.0.write(value) }
    }

    /// A single argument supplied by the caller. Dispatch may move it but cannot
    /// replace its address or length, duplicate an output or extend its lifetime.
    pub(super) struct Argument<'call, T> {
        value: T,
        _scope: CallScope<'call>,
    }

    impl<'call> CallScope<'call> {
        /// # Safety
        /// Pass each argument once, unchanged and with its original ABI type.
        /// Through this call each non-null aligned const pointer lends an initialized
        /// immutable value and each non-null aligned mutable pointer lends exclusive
        /// storage disjoint from all other arguments, with Arrow release initialized.
        /// A non-null span of representable length lends immutable initialized bytes
        /// in one allocation for the same lifetime.
        #[allow(unsafe_code)]
        pub(super) unsafe fn argument<T>(self, value: T) -> Argument<'call, T> {
            Argument { value, _scope: self }
        }
    }

    impl Argument<'_, u64> {
        pub(super) fn value(self) -> u64 { self.value }
    }

    #[cfg(feature = "ephemeral")]
    impl Argument<'_, u32> {
        pub(super) fn value(self) -> u32 { self.value }
    }

    #[cfg(feature = "ephemeral")]
    impl Argument<'_, usize> {
        pub(super) fn value(self) -> usize { self.value }
    }

    impl<'call, T> Argument<'call, *mut T> {
        #[allow(unsafe_code)]
        pub(super) fn output(self) -> Result<Output<'call, T>> {
            let pointer = self.value;
            if !pointer.is_aligned() { return Err(invalid("Output pointer is not aligned")); }
            // SAFETY: argument guarantees exclusive storage and any Arrow release field.
            // Consuming the argument lends the slot once. MaybeUninit accepts unwritten bytes.
            unsafe { pointer.cast::<MaybeUninit<T>>().as_mut() }.map(Output).ok_or_else(|| invalid("Output pointer is null"))
        }
    }

    impl<'call, T> Argument<'call, *const T> {
        #[cfg(feature = "ephemeral")]
        pub(super) fn aliases(&self, out: &Argument<'call, *mut T>) -> bool {
            std::ptr::eq(self.value, out.value)
        }

        #[allow(unsafe_code)]
        pub(super) fn input(self) -> Result<&'call T> {
            let pointer = self.value;
            if !pointer.is_aligned() { return Err(invalid("Input pointer is not aligned")); }
            // SAFETY: argument guarantees an immutable initialized input when aligned and non-null.
            unsafe { pointer.as_ref() }.ok_or_else(|| invalid("Input pointer is null"))
        }
    }

    impl<'call> Argument<'call, RtdbSlice> {
        #[cfg(feature = "ephemeral")]
        pub(super) fn optional_bytes(self) -> Result<Option<&'call [u8]>> {
            let omitted = self.value.data.is_null();
            let bytes = self.bytes()?;
            Ok((!omitted).then_some(bytes))
        }

        #[allow(unsafe_code)]
        pub(super) fn bytes(self) -> Result<&'call [u8]> {
            let span = self.value;
            if span.length == 0 {
                return Ok(&[]);
            }
            if span.data.is_null() || span.length > isize::MAX as usize {
                return Err(invalid("Input pointer or length is invalid"));
            }
            // SAFETY: argument keeps the original allocation live and immutable. The span is non-null and bounded.
            Ok(unsafe { std::slice::from_raw_parts(span.data, span.length) })
        }
    }

    /// Runs one slot. An `error` that is null or not aligned only loses the reason: the status is the same.
    ///
    /// # Safety
    /// A non-null aligned diagnostic pointer must be an exclusive output of the table's contract.
    #[allow(unsafe_code)]
    pub(super) unsafe fn call<L: Library>(
        error: *mut u64, work: impl for<'call> FnOnce(&'static Handles, CallScope<'call>) -> Answer<()>,
    ) -> i32 {
        let scope = CallScope(std::marker::PhantomData);
        let answer = catch_unwind(AssertUnwindSafe(|| {
            keystore::refuse_reentry()?;
            work(L::HANDLES, scope)
        })).unwrap_or_else(|_| Err(Fault::failed(errors::PANIC, "A native call panicked")));
        let error = if error.is_null() || !error.is_aligned() {
            None
        } else {
            // SAFETY: the diagnostic slot is exclusive and disjoint from all slot arguments.
            unsafe { scope.argument(error) }.output().ok()
        };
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
}

use boundary::call;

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

/// Gives a message as a byte value.
fn message(handles: &'static Handles, value: &impl Message, memory: &Arc<MemoryBudget>, standing: &Arc<Standing>) -> Answer<u64> {
    let value = rtdb_ipc::funded::RetainedBytes::new(value.encode_to_vec(), memory)?;
    let value = handles::NativeBytes { value, memory: Arc::clone(memory), standing: Arc::clone(standing) };
    Ok(handles.insert(Handle::Bytes(Arc::new(value)))?)
}

#[allow(unsafe_code)]
unsafe extern "C" fn handle_action<L: Library, A: slots::HandleCall<()>>(handle: u64, error: *mut u64) -> i32 {
    // SAFETY: the table lends the optional diagnostic slot. The action receives only the registry and ID.
    unsafe { call::<L>(error, |handles, _| (A::RUN)(handles, handle)) }
}

#[allow(unsafe_code)]
unsafe extern "C" fn handle_result<L: Library, A: slots::HandleResult<R>, R>(handle: u64, out: *mut R, error: *mut u64) -> i32 {
    // SAFETY: the table lends distinct writable slots and initializes the release
    // field for a schema result. The selected operation consumes the slot once.
    unsafe {
        call::<L>(error, |handles, scope| A::deliver(handles, handle, scope.argument(out).output()?))
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn database_open<L: Library>(
    config: RtdbSlice, keystore: *const RtdbKeystore, memory_bytes: usize, out: *mut u64, error: *mut u64,
) -> i32 {
    // SAFETY: the host lends the keystore table and configuration separately
    // from both writable slots. Adoption transfers the context exactly once.
    unsafe {
        call::<L>(error, |handles, scope| {
            // First, so that every later refusal releases the keystore.
            let keys = keystore::Bridge::adopt(keystore)?;
            let out = scope.argument(out).output()?.write(0);
            let config = wire::OpenConfig::decode(scope.argument(config).bytes()?).map_err(|cause| invalid(format!("Malformed OpenConfig: {cause}")))?;
            *out = durable::Durable::open(handles, &config, keys, memory_bytes)?;
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn database_request<L: Library, A: slots::DatabaseSlot>(
    first: A::First, second: A::Second, out: *mut u64, error: *mut u64,
) -> i32 {
    // SAFETY: the caller lends distinct writable slots and one immutable span.
    // Bind both arguments to the call before dispatch. Only a handle escapes.
    unsafe {
        call::<L>(error, |handles, scope| {
            let out = scope.argument(out).output()?.write(0);
            let (context, span) = A::resolve(handles, scope.argument(first), scope.argument(second))?;
            *out = (A::EXECUTE)(handles, context, span.bytes()?)?;
            Ok(())
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn input_action<L: Library, A: slots::ActionSlot>(handle: u64, argument: A::Argument, error: *mut u64) -> i32 {
    // SAFETY: the table lends a distinct optional diagnostic slot. Bind the original
    // span or operation ID before dispatch. Only spans are borrowed, once during the call.
    unsafe {
        call::<L>(error, |handles, scope| match A::action(scope.argument(argument)) {
            slots::Action::WriteChange(span) => slots::write_change(handles, handle, || span.bytes()),
            #[cfg(feature = "ephemeral")]
            slots::Action::SetSql(span) => slots::set_sql(handles, handle, || span.bytes()),
            #[cfg(feature = "ephemeral")]
            slots::Action::Prepare(operation) => sql::statement_prepare(handles, handle, operation),
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn write_rows<L: Library>(
    write: u64, table: RtdbSlice, array: *const FFI_ArrowArray, schema: *const FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    // SAFETY: the caller lends the table name and both initialized Arrow inputs
    // immutably through the copy, disjoint from the diagnostic slot.
    unsafe {
        call::<L>(error, |handles, scope| {
            let write = handles.write(write)?;
            // SAFETY: the caller lends a matching pair through the write, which copies the rows.
            let rows = arrow::RowInput::Borrowed(scope.argument(array).input()?, scope.argument(schema).input()?).import(write.durable().memory())?;
            rows.write_to(&write, scope.argument(table).bytes().and_then(text)?)
        })
    }
}

#[forbid(unsafe_code)]
fn deliver_cursor_schema(cursor: AnyCursor, out: &mut MaybeUninit<FFI_ArrowSchema>) -> Answer<()> {
    match cursor {
        #[cfg(feature = "ephemeral")]
        AnyCursor::Sql(cursor) => cursor.region.reads(|| {
            Ok(cursor.deliver_schema(|schema| arrow::export_schema(schema, cursor.region.memory()), |schema| { out.write(schema); })?)
        }),
        AnyCursor::Typed(cursor) => {
            out.write(arrow::export_schema(cursor.schema()?, cursor.durable().memory())?);
            Ok(())
        }
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn cursor_next<L: Library>(
    cursor: u64, array: *mut FFI_ArrowArray, schema: *mut FFI_ArrowSchema, has_batch: *mut u32, error: *mut u64,
) -> i32 {
    // SAFETY: all four slots are exclusive and disjoint for this call. Both
    // Arrow headers have initialized release fields, even when otherwise empty.
    unsafe {
        call::<L>(error, |handles, scope| {
            let has_batch = scope.argument(has_batch).output()?.write(0);
            let out_array = scope.argument(array).output()?;
            let out_schema = scope.argument(schema).output()?;
            deliver_cursor_batch(handles, cursor, out_array, Some(out_schema), has_batch)
        })
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn cursor_next_array<L: Library>(cursor: u64, array: *mut FFI_ArrowArray, has_batch: *mut u32, error: *mut u64) -> i32 {
    // SAFETY: the caller lends distinct array, presence and diagnostic slots.
    // Only the initialized release field is read from the array.
    unsafe {
        call::<L>(error, |handles, scope| {
            let has_batch = scope.argument(has_batch).output()?.write(0);
            let out_array = scope.argument(array).output()?;
            deliver_cursor_batch(handles, cursor, out_array, None, has_batch)
        })
    }
}

#[forbid(unsafe_code)]
fn deliver_cursor_batch(
    handles: &Handles, cursor: u64, out_array: boundary::Output<'_, FFI_ArrowArray>,
    out_schema: Option<boundary::Output<'_, FFI_ArrowSchema>>, has_batch: &mut u32,
) -> Answer<()> {
    if arrow::ArrowOutput::Array(&out_array).is_owned()
        || out_schema.as_ref().is_some_and(|schema| arrow::ArrowOutput::Schema(schema).is_owned())
    {
        return Err(invalid("Output Arrow structs are still owned").into());
    }
    match out_schema {
        Some(out_schema) => handles.cursor_next(cursor, |(array, schema)| {
            out_array.write(array);
            out_schema.write(schema);
            *has_batch = 1;
        }),
        None => handles.cursor_next_array(cursor, |array| {
            out_array.write(array);
            *has_batch = 1;
        }),
    }
}

#[cfg(test)]
#[cfg(feature = "ephemeral")]
#[allow(unsafe_code)]
mod tests;
