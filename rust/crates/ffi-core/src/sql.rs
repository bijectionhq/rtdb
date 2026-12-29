//! The SQL slots of the table: sessions, operations and statements of an ephemeral database.
//!
//! # Safety
//! The callers of these functions keep the contract that `lib.rs` states for the whole table.
//! A null, zero-length configuration span omits a message.
//! A non-null empty span supplies an empty protobuf message.

mod session;
mod settings;

use std::{mem::MaybeUninit, sync::Arc};
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use rtdb_budget::memory::MemoryBudget;
use crate::{RtdbSlice, arrow, boundary::Argument, call, calls::Running, fault::Answer, handles::{Handle, Handles}, invalid, statement, text};
use crate::slots::{Four, Slot, Three};

type Pair<'a, A, B> = (Argument<'a, A>, Argument<'a, B>);

pub(super) enum OpenSession {}
#[forbid(unsafe_code)]
impl<'a> Slot<Four<'a, u64, RtdbSlice, RtdbSlice, *mut u64>> for OpenSession {
    fn invoke(handles: &'static Handles, (database, name, application, out): Four<'a, u64, RtdbSlice, RtdbSlice, *mut u64>) -> Answer<()> {
        let out = out.output()?.write(0);
        let database = handles.database(database.value())?;
        *out = database.0.reads(|| {
            session::open(handles, &database.0, text(name.bytes()?)?, text(application.bytes()?)?)
        })?;
        Ok(())
    }
}

pub(super) enum NewStatement {}
#[forbid(unsafe_code)]
impl<'a> Slot<Four<'a, u64, RtdbSlice, u32, *mut u64>> for NewStatement {
    fn invoke(handles: &'static Handles, (session, source, bulk, out): Four<'a, u64, RtdbSlice, u32, *mut u64>) -> Answer<()> {
        let out = out.output()?.write(0);
        let bulk = bulk.value();
        if bulk > 1 {
            return Err(invalid("Only CREATE_APPEND bulk ingest is supported").into());
        }
        let session = handles.session(session.value())?;
        session.region.reads(|| {
            let statement = statement::StatementHandle::new(Arc::clone(&session), text(source.bytes()?)?, bulk == 1)?;
            *out = handles.insert(Handle::Statement(statement))?;
            Ok(())
        })
    }
}

pub(super) enum Commit {}
#[forbid(unsafe_code)]
impl<'a> Slot<Four<'a, u64, u64, u32, *mut u64>> for Commit {
    fn invoke(handles: &'static Handles, (session, operation, asynchronous, out): Four<'a, u64, u64, u32, *mut u64>) -> Answer<()> {
        let out = out.output()?.write(0);
        session::commit(handles, session.value(), operation.value(), asynchronous.value(), out)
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

#[forbid(unsafe_code)]
fn with_statement(
    handles: &'static Handles, statement: u64, operation: u64,
    work: impl FnOnce(&Arc<statement::StatementHandle>, &Running) -> Answer<()>,
) -> Answer<()> {
    let statement = handles.statement(statement)?;
    let running = statement.enter(operation)?;
    work(&statement, &running)
}

#[forbid(unsafe_code)]
pub(super) fn statement_prepare(handles: &'static Handles, statement: u64, operation: u64) -> Answer<()> {
    with_statement(handles, statement, operation, |statement, running| {
        statement.session.region.reads(|| Ok(statement.prepare(running.token())?))
    })
}

#[forbid(unsafe_code)]
fn bind(
    handles: &'static Handles, statement: u64,
    import: impl FnOnce(&Arc<MemoryBudget>) -> crate::Result<arrow::BoundArguments>,
) -> Answer<()> {
    let statement = handles.statement(statement)?;
    statement.session.region.reads(|| {
        let arguments = import(statement.session.region.memory())?;
        Ok(statement.bind(arguments)?)
    })
}

pub(super) enum BindInputs<'a> {
    Borrowed(Argument<'a, *const FFI_ArrowArray>, Argument<'a, *const FFI_ArrowSchema>),
    Retained(Argument<'a, *mut FFI_ArrowArray>, Argument<'a, *mut FFI_ArrowSchema>),
}

impl<'a> From<Pair<'a, *const FFI_ArrowArray, *const FFI_ArrowSchema>> for BindInputs<'a> {
    fn from((array, schema): Pair<'a, *const FFI_ArrowArray, *const FFI_ArrowSchema>) -> Self {
        Self::Borrowed(array, schema)
    }
}

impl<'a> From<Pair<'a, *mut FFI_ArrowArray, *mut FFI_ArrowSchema>> for BindInputs<'a> {
    fn from((array, schema): Pair<'a, *mut FFI_ArrowArray, *mut FFI_ArrowSchema>) -> Self {
        Self::Retained(array, schema)
    }
}

#[allow(unsafe_code)]
pub(super) unsafe extern "C" fn statement_bind<A: Copy, S: Copy>(
    statement: u64, array: A, schema: S, error: *mut u64,
) -> i32
where for<'a> BindInputs<'a>: From<Pair<'a, A, S>> {
    // SAFETY: the table signature selects a matching pair of initialized headers
    // distinct from the diagnostic. Only funded copies escape a shared borrow.
    // Mutable slots are exclusive and the producer keeps transferred storage live
    // and immutable until release.
    unsafe {
        call::<crate::RtdbAbi>(error, |handles, scope| bind(handles, statement, |memory| {
            let rows = match BindInputs::from((scope.argument(array), scope.argument(schema))) {
                BindInputs::Borrowed(array, schema) => arrow::RowInput::Borrowed(array.input()?, schema.input()?),
                BindInputs::Retained(array, schema) => {
                    let array = array.output()?.into_slot().assume_init_mut();
                    let schema = schema.output()?.into_slot().assume_init_mut();
                    arrow::RowInput::Retained(array, schema)
                }
            };
            rows.import(memory)?.into_arguments()
        }))
    }
}

#[forbid(unsafe_code)]
fn deliver_schema(
    handles: &'static Handles, statement: u64, operation: u64, out: &mut MaybeUninit<FFI_ArrowSchema>,
    describe: impl FnOnce(&Arc<statement::StatementHandle>, &Running) -> crate::Result<arrow::OwnedSchema>,
) -> Answer<()> {
    with_statement(handles, statement, operation, |statement, running| {
        statement.session.region.reads(|| {
            let schema = describe(statement, running)?;
            out.write(arrow::export_schema(&schema.schema, statement.session.region.memory())?);
            Ok(())
        })
    })
}

pub(super) enum OperationInputs<'a> {
    Configure { settings: Argument<'a, RtdbSlice>, characteristics: Argument<'a, RtdbSlice> },
    Schema { request: SchemaRequest<'a>, out: Argument<'a, *mut FFI_ArrowSchema> },
}

pub(super) enum SchemaRequest<'a> {
    Describe { parameters: bool },
    WithParameters(Argument<'a, *const FFI_ArrowSchema>),
}

impl<'a> From<Pair<'a, RtdbSlice, RtdbSlice>> for OperationInputs<'a> {
    fn from((settings, characteristics): Pair<'a, RtdbSlice, RtdbSlice>) -> Self {
        Self::Configure { settings, characteristics }
    }
}

impl<'a> From<Pair<'a, u32, *mut FFI_ArrowSchema>> for OperationInputs<'a> {
    fn from((flag, out): Pair<'a, u32, *mut FFI_ArrowSchema>) -> Self {
        Self::Schema { request: SchemaRequest::Describe { parameters: flag.value() != 0 }, out }
    }
}

impl<'a> From<Pair<'a, *const FFI_ArrowSchema, *mut FFI_ArrowSchema>> for OperationInputs<'a> {
    fn from((parameters, out): Pair<'a, *const FFI_ArrowSchema, *mut FFI_ArrowSchema>) -> Self {
        Self::Schema { request: SchemaRequest::WithParameters(parameters), out }
    }
}

#[allow(unsafe_code)]
pub(super) unsafe extern "C" fn operation_inputs<A: Copy, B: Copy>(
    target: u64, operation: u64, first: A, second: B, error: *mut u64,
) -> i32
where for<'a> OperationInputs<'a>: From<Pair<'a, A, B>> {
    // SAFETY: the table lends either two immutable spans or an exclusive schema
    // output with release initialized and an optional immutable input tree.
    // The diagnostic is disjoint. Reject identical headers before borrowing either.
    unsafe {
        call::<crate::RtdbAbi>(error, |handles, scope| {
            let (request, out) = match OperationInputs::from((scope.argument(first), scope.argument(second))) {
                OperationInputs::Configure { settings, characteristics } => {
                    return session::configure_request(handles, target, operation, || {
                        Ok(session::Configuration {
                            settings: settings.optional_bytes()?,
                            characteristics: characteristics.optional_bytes()?,
                        })
                    });
                }
                OperationInputs::Schema { request, out } => (request, out),
            };
            if matches!(&request, SchemaRequest::WithParameters(pointer) if pointer.aliases(&out)) {
                return Err(invalid("Parameter and output schemas must be distinct").into());
            }
            let out = out.output()?.empty_schema()?;
            match request {
                SchemaRequest::Describe { parameters } => deliver_schema(handles, target, operation, out, |statement, running| {
                    statement.schema(parameters, running.token())
                }),
                SchemaRequest::WithParameters(pointer) => {
                    let parameters = pointer.input()?;
                    deliver_schema(handles, target, operation, out, |statement, running| {
                        if parameters.release().is_none() {
                            return Err(invalid("Arrow parameter schema has already been released"));
                        }
                        // SAFETY: the producer lends this live tree immutably through conversion.
                        let schema = arrow::ForeignSchema::borrow(parameters);
                        let types = arrow::read_parameter_types(schema, statement.session.region.memory())?;
                        statement.schema_with_types(false, Some(types), running.token())
                    })
                }
            }
        })
    }
}

pub(super) enum SessionAction {}
#[forbid(unsafe_code)]
impl<'a> Slot<Three<'a, u64, u64, u32>> for SessionAction {
    fn invoke(handles: &'static Handles, (session, operation, action): Three<'a, u64, u64, u32>) -> Answer<()> {
        session::action(handles, session.value(), operation.value(), action.value())
    }
}

pub(super) enum Query {}
#[forbid(unsafe_code)]
impl<'a> Slot<Three<'a, u64, u64, *mut u64>> for Query {
    fn invoke(handles: &'static Handles, (statement, operation, cursor): Three<'a, u64, u64, *mut u64>) -> Answer<()> {
        let out = cursor.output()?.write(0);
        with_statement(handles, statement.value(), operation.value(), |statement, running| {
            statement.session.region.reads(|| {
                *out = handles.insert(Handle::Cursor(statement.query(running.token())?))?;
                Ok(())
            })
        })
    }
}

pub(super) enum Update {}
#[forbid(unsafe_code)]
impl<'a> Slot<Three<'a, u64, u64, *mut i64>> for Update {
    fn invoke(handles: &'static Handles, (statement, operation, affected): Three<'a, u64, u64, *mut i64>) -> Answer<()> {
        let affected = affected.output()?.write(-1);
        with_statement(handles, statement.value(), operation.value(), |statement, running| {
            *affected = statement.session.region.writes(|| statement.update(running.token()))?;
            Ok(())
        })
    }
}
