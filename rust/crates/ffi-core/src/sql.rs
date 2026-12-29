//! The SQL slots of the table: sessions, operations and statements of an ephemeral database.
//!
//! # Safety
//! The callers of these functions keep the contract that `lib.rs` states for the whole table.
//! A null, zero-length configuration span omits a message.
//! A non-null empty span supplies an empty protobuf message.

mod session;
mod settings;

use std::sync::Arc;
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use crate::{RtdbSlice, arrow, bytes, call, calls::Running, fault::Answer, handles::{Handle, Handles}, input, invalid, output, statement, text};

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn session_open(
    database: u64, name: RtdbSlice, application_name: RtdbSlice, out: *mut u64, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?.write(0);
            let database = handles.database(database)?;
            *out = database.0.reads(|| {
                let db_name = bytes(name).and_then(text)?;
                let app_name = bytes(application_name).and_then(text)?;
                session::open(handles, &database.0, db_name, app_name)
            })?;
            Ok(())
        })
    }
}

/// Applies typed `rtdb.session.v1.Settings` and/or `rtdb.session.v1.TxnCharacteristics` protobuf bytes.
#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn session_configure(
    session: u64, operation: u64, settings: RtdbSlice, characteristics: RtdbSlice, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let session = handles.session(session)?;
            session.region.reads(|| {
                let running = session.region.calls().enter(&handles.cancellation(operation, &session)?, &session, None);
                let token = running.token().clone();
                let settings_bytes = bytes(settings)?;
                let txn_bytes = bytes(characteristics)?;
                session::configure(
                    &session, token,
                    (!settings.data.is_null()).then_some(settings_bytes),
                    (!characteristics.data.is_null()).then_some(txn_bytes),
                )
            })
        })
    }
}

pub(super) enum DriverInfo {}
impl crate::slots::HandleCall<u64> for DriverInfo {
    const RUN: crate::slots::Operation<u64> = session::driver_info;
}

pub(super) enum NewOperation {}
impl crate::slots::HandleCall<u64> for NewOperation {
    const RUN: crate::slots::Operation<u64> = session::operation;
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn session_action(session: u64, operation: u64, action: u32, error: *mut u64) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| session::action(handles, session, operation, action))
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn session_commit_result(
    session: u64, operation: u64, asynchronous: u32, out: *mut u64, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?.write(0);
            session::commit(handles, session, operation, asynchronous, out)
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_new(
    session: u64, source: RtdbSlice, bulk: u32, out: *mut u64, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?.write(0);
            if bulk > 1 {
                return Err(invalid("Only CREATE_APPEND bulk ingest is supported").into());
            }
            let session = handles.session(session)?;
            session.region.reads(|| {
                let statement = statement::StatementHandle::new(Arc::clone(&session), bytes(source).and_then(text)?, bulk == 1)?;
                *out = handles.insert(Handle::Statement(statement))?;
                Ok(())
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_set_sql(statement: u64, source: RtdbSlice, error: *mut u64) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let statement = handles.statement(statement)?;
            statement.session.region.reads(|| Ok(statement.replace_source(bytes(source).and_then(text)?, false)?))
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_prepare(statement: u64, operation: u64, error: *mut u64) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let statement = handles.statement(statement)?;
            let running = statement.enter(operation)?;
            statement.session.region.reads(|| Ok(statement.prepare(running.token())?))
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_bind(
    statement: u64, array: *const FFI_ArrowArray, schema: *const FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let statement = handles.statement(statement)?;
            statement.session.region.reads(|| {
                // SAFETY: the producer lends matching C Data inputs through the call.
                // Only funded copies of their buffers reach the statement.
                let rows = arrow::import_rows(input(array)?, input(schema)?, statement.session.region.memory())?;
                Ok(statement.bind(rows.copy_arguments()?)?)
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_bind_retained(
    statement: u64, array: *mut FFI_ArrowArray, schema: *mut FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let statement = handles.statement(statement)?;
            statement.session.region.reads(|| {
                // Both are initialized inputs whose ownership the caller offers to transfer.
                let array = output(array)?.assume_init_mut();
                let schema = output(schema)?.assume_init_mut();
                let rows = arrow::import_retained_arguments(array, schema, statement.session.region.memory())?;
                Ok(statement.bind(rows)?)
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_schema(
    statement: u64, operation: u64, parameters: u32, out: *mut FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?;
            if arrow::schema_owned(out) { return Err(invalid("Output Arrow schema is still owned").into()); }
            let statement = handles.statement(statement)?;
            let running = statement.enter(operation)?;
            statement.session.region.reads(|| {
                let schema = statement.schema(parameters != 0, running.token())?;
                out.write(arrow::export_schema(&schema.schema, statement.session.region.memory())?);
                Ok(())
            })
        })
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe extern "C" fn statement_schema_with_parameters(
    statement: u64, operation: u64, parameters: *const FFI_ArrowSchema, out: *mut FFI_ArrowSchema, error: *mut u64,
) -> i32 {
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            if std::ptr::eq(parameters, out) {
                return Err(invalid("Parameter and output schemas must be distinct").into());
            }
            let out = output(out)?;
            if arrow::schema_owned(out) { return Err(invalid("Output Arrow schema is still owned").into()); }
            let parameters = input(parameters)?;
            let statement = handles.statement(statement)?;
            let running = statement.enter(operation)?;
            statement.session.region.reads(|| {
                let memory = statement.session.region.memory();
                if parameters.release().is_none() {
                    return Err(invalid("Arrow parameter schema has already been released").into());
                }
                // SAFETY: the producer lends the live, immutable schema tree through this call.
                let schema = arrow::ForeignSchema::borrow(parameters);
                let types = arrow::read_parameter_types(schema, memory)?;
                let schema = statement.schema_with_types(false, Some(types), running.token())?;
                out.write(arrow::export_schema(&schema.schema, memory)?);
                Ok(())
            })
        })
    }
}

type Execute<T> = fn(&'static Handles, &Arc<statement::StatementHandle>, &Running, &mut T) -> Answer<()>;

pub(super) trait Execution {
    type Output: Copy;
    const EMPTY: Self::Output;
    const RUN: Execute<Self::Output>;
}

pub(super) enum Query {}
impl Execution for Query {
    type Output = u64;
    const EMPTY: u64 = 0;
    const RUN: Execute<u64> = |handles, statement, running, out| {
        statement.session.region.reads(|| {
            *out = handles.insert(Handle::Cursor(statement.query(running.token())?))?;
            Ok(())
        })
    };
}

pub(super) enum Update {}
impl Execution for Update {
    type Output = i64;
    const EMPTY: i64 = -1;
    const RUN: Execute<i64> = |_, statement, running, affected| {
        *affected = statement.session.region.writes(|| statement.update(running.token()))?;
        Ok(())
    };
}

#[allow(unsafe_code)]
pub(super) unsafe extern "C" fn execute<E: Execution>(statement: u64, operation: u64, out: *mut E::Output, error: *mut u64) -> i32 {
    // SAFETY: the table lends distinct writable result and diagnostic slots.
    // Initialize the typed result before lookup and pass only its exclusive borrow to RUN.
    unsafe {
        call::<crate::RtdbAbi>(error, |handles| {
            let out = output(out)?.write(E::EMPTY);
            let statement = handles.statement(statement)?;
            let running = statement.enter(operation)?;
            (E::RUN)(handles, &statement, &running, out)
        })
    }
}
