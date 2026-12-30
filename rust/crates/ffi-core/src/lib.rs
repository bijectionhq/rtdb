//! Shared implementation of `include/rtdb_embedded.h`, `include/rtdb_sql.h` and `include/rtdb.h`.
//!
//! # Safety
//! The table rejects wrapping top-level argument ranges before accessing them and ignores wrapping diagnostic slots.
//! For addressable arguments the caller supplies the following guarantees.
//! Until the call returns, an input pointer is null or readable for the length beside it, and an output pointer is null or a
//! writable, aligned slot of its type that no other argument overlaps.
//! Only the release field of an Arrow output must be initialized.
//! Arrow inputs, including the structures transferred by a retained bind, are initialized C Data Interface values.
//! Each live array and schema pair describes the same data.
//! The producer keeps borrowed trees and buffers immutable and live through the call.
//! For `statement_bind_retained` the caller lends both initialized headers exclusively in distinct writable slots.
//! If the call takes the structures, their backing stays live and immutable until each respective release.
//! Their callbacks must accept moved headers and be safe to invoke on any thread.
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
        retain: handle_slot::<L, slots::Retain, _>,
        release: handle_action::<L, slots::Release>,
        close: handle_action::<L, slots::Close>,
        cancel: handle_action::<L, slots::Cancel>,
        bytes: handle_slot::<L, slots::ReadBytes, _>,
        error_bytes: handle_slot::<L, slots::ErrorBytes, _>,
        database_open: slot_four::<L, slots::OpenDirectory, _, _, _, _>,
        database_status: handle_slot::<L, slots::DatabaseStatus, _>,
        database_drive: slot_three::<L, slots::Drive, _, _, _>,
        write_open: slot_three::<L, slots::OpenWrite, _, _, _>,
        write_change: handle_slot::<L, slots::WriteChange, _>,
        write_rows: slot_four::<L, slots::WriteRows, _, _, _, _>,
        write_commit: handle_slot::<L, slots::WriteCommit, _>,
        commit_settle: handle_slot::<L, slots::CommitSettle, _>,
        database_query: slot_three::<L, slots::Query, _, _, _>,
        cursor_schema: handle_slot::<L, slots::CursorSchema, _>,
        cursor_next: slot_four::<L, slots::CursorNext, _, _, _, _>,
        cursor_next_array: slot_three::<L, slots::CursorNext, _, _, _>,
        cursor_consumer_error: handle_action::<L, slots::CursorConsumerError>,
    }
}

static EMBEDDED: RtdbEmbeddedAbi = directory_table::<RtdbEmbeddedAbi>();

pub fn embedded_abi() -> &'static RtdbEmbeddedAbi { &EMBEDDED }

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
        query: slot_three::<RtdbSqlAbi, slots::SqlQuery, _, _, _>,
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
    retain: handle_slot::<RtdbAbi, slots::Retain, _>,
    release: handle_action::<RtdbAbi, slots::Release>,
    close: handle_action::<RtdbAbi, slots::Close>,
    cancel: handle_action::<RtdbAbi, slots::Cancel>,
    bytes: handle_slot::<RtdbAbi, slots::ReadBytes, _>,
    error_bytes: handle_slot::<RtdbAbi, slots::ErrorBytes, _>,
    database_open: slot_four::<RtdbAbi, slots::OpenDirectory, _, _, _, _>,
    database_open_ephemeral: slot_three::<RtdbAbi, slots::OpenEphemeral, _, _, _>,
    database_status: handle_slot::<RtdbAbi, slots::DatabaseStatus, _>,
    database_drive: slot_three::<RtdbAbi, slots::Drive, _, _, _>,
    write_open: slot_three::<RtdbAbi, slots::OpenWrite, _, _, _>,
    write_change: handle_slot::<RtdbAbi, slots::WriteChange, _>,
    write_rows: slot_four::<RtdbAbi, slots::WriteRows, _, _, _, _>,
    write_commit: handle_slot::<RtdbAbi, slots::WriteCommit, _>,
    commit_settle: handle_slot::<RtdbAbi, slots::CommitSettle, _>,
    database_query: slot_three::<RtdbAbi, slots::Query, _, _, _>,
    cursor_schema: handle_slot::<RtdbAbi, slots::CursorSchema, _>,
    cursor_next: slot_four::<RtdbAbi, slots::CursorNext, _, _, _, _>,
    cursor_next_array: slot_three::<RtdbAbi, slots::CursorNext, _, _, _>,
    cursor_consumer_error: handle_action::<RtdbAbi, slots::CursorConsumerError>,
    session_open: slot_four::<RtdbAbi, sql::OpenSession, _, _, _, _>,
    session_configure: slot_four::<RtdbAbi, sql::Configure, _, _, _, _>,
    session_action: slot_three::<RtdbAbi, sql::SessionAction, _, _, _>,
    session_commit_result: slot_four::<RtdbAbi, sql::Commit, _, _, _, _>,
    session_driver_info: handle_slot::<RtdbAbi, sql::DriverInfo, _>,
    operation_new: handle_slot::<RtdbAbi, sql::NewOperation, _>,
    statement_new: slot_four::<RtdbAbi, sql::NewStatement, _, _, _, _>,
    statement_set_sql: handle_slot::<RtdbAbi, slots::SetSql, _>,
    statement_prepare: handle_slot::<RtdbAbi, sql::Prepare, _>,
    statement_bind: slot_three::<RtdbAbi, sql::Bind, u64, *const FFI_ArrowArray, *const FFI_ArrowSchema>,
    statement_bind_retained: slot_three::<RtdbAbi, sql::Bind, u64, *mut FFI_ArrowArray, *mut FFI_ArrowSchema>,
    statement_schema: slot_four::<RtdbAbi, sql::Describe, _, _, _, _>,
    statement_schema_with_parameters: slot_four::<RtdbAbi, sql::DescribeWithParameters, _, _, _, _>,
    statement_query: slot_three::<RtdbAbi, sql::Query, _, _, _>,
    statement_update: slot_three::<RtdbAbi, sql::Update, _, _, _>,
};

#[cfg(feature = "ephemeral")]
pub fn ephemeral_abi() -> &'static RtdbAbi {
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
    use super::{FFI_ArrowArray, FFI_ArrowSchema, RtdbKeystore};
    use super::{Answer, MaybeUninit, Result, RtdbSlice, errors, fault::Fault, invalid};

    /// A valid layout alone does not ensure the end address fits at this base.
    /// The producer still guarantees the allocation and its contents.
    #[forbid(unsafe_code)]
    pub(super) fn check_extent<T>(base: *const T, count: usize, message: &'static str) -> Result<()> {
        let layout = std::alloc::Layout::array::<T>(count).map_err(|_| invalid(message))?;
        base.addr().checked_add(layout.size()).ok_or_else(|| invalid(message))?;
        Ok(())
    }

    /// The slot callback must work for any lifetime chosen by `Call::run`.
    /// Its borrows of caller storage therefore cannot escape into the static registry.
    #[derive(Clone, Copy)]
    pub(super) struct CallScope<'call>(std::marker::PhantomData<&'call ()>);

    /// An exclusive table output. For Arrow headers only the release field
    /// is known to be initialized. Giving up the slot consumes that guarantee.
    pub(super) struct Output<'call, T>(&'call mut MaybeUninit<T>);

    #[forbid(unsafe_code)]
    impl<T> Output<'_, T> {
        pub(super) fn as_ptr(&self) -> *const T { self.0.as_ptr() }
    }

    // Arrow headers own release callbacks and cannot take this direct write path.
    #[forbid(unsafe_code)]
    impl<'call, T: Copy> Output<'call, T> {
        pub(super) fn write(self, value: T) -> &'call mut T { self.0.write(value) }
    }

    #[forbid(unsafe_code)]
    impl<'call> Output<'call, FFI_ArrowSchema> {
        pub(super) fn empty_schema(self) -> Result<&'call mut MaybeUninit<FFI_ArrowSchema>> {
            if self.is_owned()? { return Err(invalid("Output Arrow schema is still owned")); }
            Ok(self.0)
        }
    }

    type BatchSlots<'a> = (&'a mut MaybeUninit<FFI_ArrowArray>, Option<&'a mut MaybeUninit<FFI_ArrowSchema>>);

    #[forbid(unsafe_code)]
    impl<'call> Output<'call, FFI_ArrowArray> {
        pub(super) fn empty_batch(self, schema: Option<Output<'call, FFI_ArrowSchema>>) -> Result<BatchSlots<'call>> {
            if self.is_owned()? || matches!(schema.as_ref(), Some(slot) if slot.is_owned()?) {
                return Err(invalid("Output Arrow structs are still owned"));
            }
            Ok((self.0, schema.map(|slot| slot.0)))
        }
    }

    /// An argument or ordered tuple supplied by the caller. Dispatch may move it but cannot
    /// replace its address or length, duplicate an output or extend its lifetime.
    pub(super) struct Argument<'call, T> {
        value: T,
        _scope: CallScope<'call>,
    }

    #[forbid(unsafe_code)]
    impl<'call, T> Argument<'call, (u64, T)> {
        pub(super) fn handle_args(self) -> (u64, Argument<'call, T>) {
            let (handle, value) = self.value;
            (handle, Argument { value, _scope: self._scope })
        }
    }

    type Parts3<'a, A, B, C> = (Argument<'a, A>, Argument<'a, B>, Argument<'a, C>);
    type Parts4<'a, A, B, C, D> = (Argument<'a, A>, Argument<'a, B>, Argument<'a, C>, Argument<'a, D>);

    #[forbid(unsafe_code)]
    impl<'call, A, B, C> Argument<'call, (A, B, C)> {
        pub(super) fn split(self) -> Parts3<'call, A, B, C> {
            let (a, b, c) = self.value;
            (
                Argument { value: a, _scope: self._scope },
                Argument { value: b, _scope: self._scope },
                Argument { value: c, _scope: self._scope },
            )
        }
    }

    #[forbid(unsafe_code)]
    impl<'call, A, B, C, D> Argument<'call, (A, B, C, D)> {
        pub(super) fn split(self) -> Parts4<'call, A, B, C, D> {
            let (a, b, c, d) = self.value;
            (
                Argument { value: a, _scope: self._scope },
                Argument { value: b, _scope: self._scope },
                Argument { value: c, _scope: self._scope },
                Argument { value: d, _scope: self._scope },
            )
        }
    }

    // Only intact table signatures can supply a pair. In particular, cursor
    // outputs have the same pointer types as retained inputs but a fourth argument.
    pub(super) struct Rows<'a, 's>(Pair<'a, 's>);

    enum Pair<'a, 's> {
        Borrowed(Argument<'a, *const FFI_ArrowArray>, Argument<'s, *const FFI_ArrowSchema>),
        #[cfg(feature = "ephemeral")]
        Retained(Exclusive<'a, FFI_ArrowArray>, Exclusive<'s, FFI_ArrowSchema>),
    }

    #[forbid(unsafe_code)]
    impl<'a> Argument<'a, (u64, RtdbSlice, *const FFI_ArrowArray, *const FFI_ArrowSchema)> {
        pub(super) fn write_args(self) -> (u64, Argument<'a, RtdbSlice>, Rows<'a, 'a>) {
            let (write, table, array, schema) = self.split();
            (write.value(), table, Rows(Pair::Borrowed(array, schema)))
        }
    }

    #[cfg(feature = "ephemeral")]
    #[forbid(unsafe_code)]
    impl<'a> Argument<'a, (u64, *const FFI_ArrowArray, *const FFI_ArrowSchema)> {
        pub(super) fn bind_args(self) -> (u64, Rows<'a, 'a>) {
            let (statement, array, schema) = self.split();
            (statement.value(), Rows(Pair::Borrowed(array, schema)))
        }
    }

    #[cfg(feature = "ephemeral")]
    #[forbid(unsafe_code)]
    impl<'a> Argument<'a, (u64, *mut FFI_ArrowArray, *mut FFI_ArrowSchema)> {
        pub(super) fn bind_args(self) -> (u64, Rows<'a, 'a>) {
            let (statement, array, schema) = self.split();
            // Only this complete signature promises two initialized mutable headers.
            let array = Exclusive { pointer: array.value, _scope: array._scope };
            let schema = Exclusive { pointer: schema.value, _scope: schema._scope };
            (statement.value(), Rows(Pair::Retained(array, schema)))
        }
    }

    pub(super) enum Headers<'a, 's> {
        Borrowed(&'a FFI_ArrowArray, &'s FFI_ArrowSchema),
        #[cfg(feature = "ephemeral")]
        Retained(&'a mut FFI_ArrowArray, &'s mut FFI_ArrowSchema),
    }

    #[forbid(unsafe_code)]
    impl<'a, 's> Rows<'a, 's> {
        pub(super) fn into_headers(self) -> Result<Headers<'a, 's>> {
            Ok(match self.0 {
                Pair::Borrowed(array, schema) => Headers::Borrowed(array.input()?, schema.input()?),
                #[cfg(feature = "ephemeral")]
                Pair::Retained(array, schema) => Headers::Retained(array.borrow()?, schema.borrow()?),
            })
        }
    }

    #[cfg(all(test, feature = "ephemeral"))]
    #[allow(unsafe_code)]
    impl<'a, 's> Rows<'a, 's> {
        /// # Safety
        /// Live headers must describe one C Data export with immutable buffers
        /// for the array borrow and an immutable schema tree for the schema borrow.
        pub(super) unsafe fn borrowed(array: &'a FFI_ArrowArray, schema: &'s FFI_ArrowSchema) -> Self {
            Self(Pair::Borrowed(
                Argument { value: array, _scope: CallScope(std::marker::PhantomData) },
                Argument { value: schema, _scope: CallScope(std::marker::PhantomData) },
            ))
        }

        /// # Safety
        /// Live headers must describe one transferable C Data export whose
        /// backing stays immutable and live until release on any thread.
        pub(super) unsafe fn retained(array: &'a mut FFI_ArrowArray, schema: &'s mut FFI_ArrowSchema) -> Self {
            Self(Pair::Retained(
                Exclusive { pointer: array, _scope: CallScope(std::marker::PhantomData) },
                Exclusive { pointer: schema, _scope: CallScope(std::marker::PhantomData) },
            ))
        }
    }

    impl Argument<'_, u64> {
        pub(super) fn value(self) -> u64 { self.value }
    }

    #[cfg(feature = "ephemeral")]
    impl Argument<'_, u32> {
        pub(super) fn value(self) -> u32 { self.value }
    }

    impl Argument<'_, usize> {
        pub(super) fn value(self) -> usize { self.value }
    }

    /// The call lends one exclusive T when the address checks pass.
    /// Ordinary outputs can promise only MaybeUninit<T>, even for Arrow.
    struct Exclusive<'call, T> {
        pointer: *mut T,
        _scope: CallScope<'call>,
    }

    impl<'call, T: 'call> Exclusive<'call, T> {
        fn borrow(self) -> Result<&'call mut T> {
            #[forbid(unsafe_code)]
            let mut pointer = {
                if !self.pointer.is_aligned() { return Err(invalid("Output pointer is not aligned")); }
                check_extent(self.pointer.cast_const(), 1, "Output exceeds addressable memory")?;
                std::ptr::NonNull::new(self.pointer).ok_or_else(|| invalid("Output pointer is null"))?
            };
            // SAFETY: consuming the exclusive loan projects it once. Only retained
            // binds supply initialized headers. All other slots use MaybeUninit.
            // The checked non-null pointer covers one aligned, nonwrapping slot.
            #[allow(unsafe_code)]
            let slot = unsafe { pointer.as_mut() };
            Ok(slot)
        }
    }

    #[forbid(unsafe_code)]
    impl<'call, T: 'call> Argument<'call, *mut T> {
        pub(super) fn output(self) -> Result<Output<'call, T>> {
            let slot = Exclusive { pointer: self.value.cast::<MaybeUninit<T>>(), _scope: self._scope };
            slot.borrow().map(Output)
        }
    }

    /// Dispatch supplies argument extents, the output loan supplies one callback,
    /// and the schema decoder supplies prefixes of producer allocations.
    enum Input<'a, T> {
        Argument { pointer: *const T, count: usize, _scope: CallScope<'a> },
        Release(super::arrow::ReleaseField<'a, T>),
        Schema(super::arrow::SchemaPrefix<'a, T>),
    }

    #[forbid(unsafe_code)]
    impl<'a, T: 'a> super::arrow::ReleaseField<'a, T> {
        pub(crate) fn borrow(self) -> Result<&'a T> {
            Input::Release(self).first("Arrow release field exceeds addressable memory")
        }
    }

    #[forbid(unsafe_code)]
    impl<'a, T: 'a> super::arrow::SchemaPrefix<'a, T> {
        pub(crate) fn borrow(self, overflow: &'static str) -> Result<&'a [T]> {
            Input::Schema(self).borrow(overflow)?.ok_or_else(|| invalid("Arrow schema children pointer is null"))
        }
    }

    impl<'call, T: 'call> Input<'call, T> {
        #[forbid(unsafe_code)]
        fn first(self, overflow: &'static str) -> Result<&'call T> {
            self.borrow(overflow)?.and_then(<[T]>::first).ok_or_else(|| invalid("Input pointer is null"))
        }

        fn borrow(self, overflow: &'static str) -> Result<Option<&'call [T]>> {
            #[forbid(unsafe_code)]
            let range = match self {
                Self::Argument { pointer, count, .. } => {
                    if count == 0 { return Ok(Some(&[])); }
                    if pointer.is_null() { return Ok(None); }
                    if !pointer.is_aligned() { return Err(invalid("Input pointer is not aligned")); }
                    check_extent(pointer, count, overflow)?;
                    std::ptr::slice_from_raw_parts(pointer, count)
                }
                Self::Release(field) => {
                    let pointer = field.into_ptr();
                    if pointer.is_null() { return Ok(None); }
                    if !pointer.is_aligned() { return Err(invalid("Arrow release field is not aligned")); }
                    check_extent(pointer, 1, overflow)?;
                    std::ptr::slice_from_raw_parts(pointer, 1)
                }
                Self::Schema(prefix) => {
                    let (pointer, count) = prefix.into_parts();
                    if count == 0 { return Ok(Some(&[])); }
                    check_extent(pointer, count, overflow)?;
                    // Absent metadata was skipped and bytes have unit alignment.
                    // Only a nonempty child array can fail these checks.
                    if pointer.is_null() { return Ok(None); }
                    if !pointer.is_aligned() { return Err(invalid("Arrow schema children pointer is not aligned")); }
                    std::ptr::slice_from_raw_parts(pointer, count)
                }
            };
            // SAFETY: each loan covers one immutable, initialized range
            // for the borrow. Arguments lend the original bytes, an Arrow header,
            // or the keystore size word and, only on a size match, the table.
            // ReleaseField lends only the initialized callback at the matching
            // C offset while the exclusive output is shared. SchemaPrefix lends
            // the declared child slots or the metadata prefix through the current
            // word or payload. All paths check alignment, non-nullness, layout
            // and end address before borrowing any elements.
            #[allow(unsafe_code)]
            let elements = unsafe { range.as_ref() };
            Ok(elements)
        }
    }

    #[forbid(unsafe_code)]
    impl<'call, T: 'call> Argument<'call, *const T> {
        #[cfg(feature = "ephemeral")]
        pub(super) fn aliases(&self, out: &Argument<'call, *mut T>) -> bool {
            std::ptr::eq(self.value, out.value)
        }

        fn arrow_input(self) -> Result<&'call T> where T: ArrowHeader {
            let input = Input::Argument { pointer: self.value, count: 1, _scope: self._scope };
            input.first("Arrow input exceeds addressable memory")
        }
    }

    // Only Arrow inputs promise a whole header before any field is inspected.
    trait ArrowHeader {}
    impl ArrowHeader for super::FFI_ArrowArray {}
    impl ArrowHeader for super::FFI_ArrowSchema {}

    #[forbid(unsafe_code)]
    impl<'call> Argument<'call, *const super::FFI_ArrowArray> {
        pub(super) fn input(self) -> Result<&'call super::FFI_ArrowArray> { self.arrow_input() }
    }

    #[forbid(unsafe_code)]
    impl<'call> Argument<'call, *const super::FFI_ArrowSchema> {
        pub(super) fn input(self) -> Result<&'call super::FFI_ArrowSchema> { self.arrow_input() }
    }

    #[forbid(unsafe_code)]
    impl<'call> Argument<'call, *const RtdbKeystore> {
        pub(super) fn into_keystore(self) -> Answer<(RtdbKeystore, CallScope<'call>)> {
            const _: () = assert!(std::mem::offset_of!(RtdbKeystore, size) == 0);
            const RANGE: &str = "The keystore exceeds addressable memory";
            let invalid = |message: &'static str| Fault::refused(errors::INVALID_KEYSTORE, message);
            if self.value.is_null() || !self.value.is_aligned() {
                return Err(invalid("The keystore is null or not aligned"));
            }
            // Even a readable first word must not be touched if the table would wrap.
            check_extent(self.value, 1, RANGE).map_err(|_| invalid(RANGE))?;
            let word = Input::Argument { pointer: self.value.cast::<usize>(), count: 1, _scope: self._scope };
            if *word.first(RANGE).map_err(|_| invalid(RANGE))? != size_of::<RtdbKeystore>() {
                return Err(invalid("The keystore has another size than sizeof(RtdbKeystore)"));
            }
            let table = Input::Argument { pointer: self.value, count: 1, _scope: self._scope };
            let keys = table.first(RANGE).map_err(|_| invalid(RANGE))?;
            Ok((*keys, self._scope))
        }
    }

    #[forbid(unsafe_code)]
    impl<'call> Argument<'call, RtdbSlice> {
        #[cfg(feature = "ephemeral")]
        pub(super) fn optional_bytes(self) -> Result<Option<&'call [u8]>> {
            let omitted = self.value.data.is_null();
            let bytes = self.bytes()?;
            Ok((!omitted).then_some(bytes))
        }

        pub(super) fn bytes(self) -> Result<&'call [u8]> {
            let input = Input::Argument { pointer: self.value.data, count: self.value.length, _scope: self._scope };
            let message = "Input pointer or length is invalid";
            input.borrow(message)?.ok_or_else(|| invalid(message))
        }
    }

    pub(super) mod entry {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        use super::{Argument, CallScope};
        use crate::{Answer, Handles, Library, errors, fault::Fault, keystore, slots};

        /// One complete table invocation, constructed only by the unsafe entry points below.
        /// The arguments and diagnostic stay private and are consumed together before return.
        ///
        /// # Invariant
        /// Pass the entire ordered ABI argument list once, unchanged, with the diagnostic separate.
        /// For each top-level argument these obligations apply when its layout and end address fit.
        /// A non-null aligned diagnostic must be exclusive and disjoint from all other arguments.
        /// In write_rows and either bind signature, the array and schema are a
        /// matching initialized pair. When both are live the schema describes the
        /// array under the C Data Interface and the ForeignSchema invariant.
        /// Borrowed buffers stay live and immutable through the call.
        /// The three-argument mutable pair is exclusively a retained bind, never
        /// output storage. Its buffers remain immutable and live through release.
        /// Both release callbacks must accept moved headers on any thread.
        /// An aligned non-null keystore lends its size word and, only on a size match,
        /// the initialized table. The host offers one transfer of its context and
        /// keeps callbacks and context valid under rtdb_types.h through release.
        /// Each other non-null aligned const pointer lends an initialized immutable
        /// value through the call. Each non-null aligned mutable pointer lends exclusive
        /// storage disjoint from all other arguments, with Arrow release initialized.
        /// A live const Arrow schema lends its entire immutable C Data tree
        /// under the ForeignSchema invariant for the call lifetime.
        /// A non-null span of representable length lends immutable initialized bytes
        /// in one allocation for the same lifetime.
        struct Call<T> {
            args: T,
            error: *mut u64,
        }

        #[forbid(unsafe_code)]
        impl<T> Call<T> {
            fn run<L: Library>(self, work: impl for<'call> FnOnce(&'static Handles, Argument<'call, T>) -> Answer<()>) -> i32 {
                let Self { args, error } = self;
                let scope = CallScope(std::marker::PhantomData);
                let answer = catch_unwind(AssertUnwindSafe(|| {
                    keystore::refuse_reentry()?;
                    work(L::HANDLES, Argument { value: args, _scope: scope })
                })).unwrap_or_else(|_| Err(Fault::failed(errors::PANIC, "A native call panicked")));
                let error = if error.is_null() || !error.is_aligned() {
                    None
                } else {
                    Argument { value: error, _scope: scope }.output().ok()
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

        /// # Safety
        /// The fixture must uphold the same Call invariant as the matching table entry.
        #[cfg(test)]
        #[allow(unsafe_code)]
        pub(crate) unsafe fn call<L: Library, T: Copy>(
            args: T, error: *mut u64, work: impl for<'call> FnOnce(&'static Handles, Argument<'call, T>) -> Answer<()>,
        ) -> i32 {
            Call { args, error }.run::<L>(work)
        }

        /// # Safety
        /// The caller lends a disjoint diagnostic slot under the table contract.
        #[allow(unsafe_code)]
        pub(crate) unsafe extern "C" fn handle_action<L: Library, A: slots::HandleCall<()>>(handle: u64, error: *mut u64) -> i32 {
            #[forbid(unsafe_code)]
            {
                Call { args: handle, error }.run::<L>(|handles, id| (A::RUN)(handles, id.value()))
            }
        }

        /// # Safety
        /// The table lends an operation ID, immutable span or exclusive output with
        /// release initialized for Arrow. The diagnostic is disjoint.
        #[allow(unsafe_code)]
        pub(crate) unsafe extern "C" fn handle_slot<L: Library, A: slots::HandleSlot<T>, T: Copy>(
            handle: u64, argument: T, error: *mut u64,
        ) -> i32 {
            #[forbid(unsafe_code)]
            {
                Call { args: (handle, argument), error }.run::<L>(|handles, args| {
                    let (handle, argument) = args.handle_args();
                    A::invoke(handles, handle, argument)
                })
            }
        }

        /// # Safety
        /// The caller lends immutable spans and disjoint exclusive outputs including
        /// the diagnostic, with release initialized for Arrow outputs. A bind lends
        /// a matched initialized pair, exclusively for retained inputs with backing
        /// live through release. The complete signature distinguishes these cases.
        #[allow(unsafe_code)]
        pub(crate) unsafe extern "C" fn slot_three<L: Library, S, A: Copy, B: Copy, C: Copy>(
            first: A, second: B, third: C, error: *mut u64,
        ) -> i32
        where for<'a> S: slots::Slot<slots::Three<'a, A, B, C>> {
            #[forbid(unsafe_code)]
            {
                Call { args: (first, second, third), error }.run::<L>(|handles, args| S::invoke(handles, args))
            }
        }

        /// # Safety
        /// The caller lends immutable spans and distinct exclusive result and diagnostic
        /// slots. Arrow outputs have release initialized and a live parameter schema
        /// lends its immutable tree. Directory open lends the keystore size word and
        /// a complete table only on a size match, with one context transfer under
        /// rtdb_types.h. A write lends a matched initialized Arrow pair through the copy.
        #[allow(unsafe_code)]
        pub(crate) unsafe extern "C" fn slot_four<L: Library, S, A: Copy, B: Copy, C: Copy, D: Copy>(
            first: A, second: B, third: C, fourth: D, error: *mut u64,
        ) -> i32
        where for<'a> S: slots::Slot<slots::Four<'a, A, B, C, D>> {
            #[forbid(unsafe_code)]
            {
                Call { args: (first, second, third, fourth), error }.run::<L>(|handles, args| S::invoke(handles, args))
            }
        }
    }
}

use boundary::entry::{handle_action, handle_slot, slot_three, slot_four};
#[cfg(test)]
use boundary::entry::call;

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

#[forbid(unsafe_code)]
fn deliver_cursor_batch(
    handles: &Handles, cursor: u64, out_array: boundary::Output<'_, FFI_ArrowArray>,
    out_schema: Option<boundary::Output<'_, FFI_ArrowSchema>>, has_batch: &mut u32,
) -> Answer<()> {
    let (out_array, out_schema) = out_array.empty_batch(out_schema)?;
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
