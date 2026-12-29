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

type Pair<'a, A, B> = (Argument<'a, A>, Argument<'a, B>);

pub(super) enum HandleRequest<'a> {
    OpenSession { name: Argument<'a, RtdbSlice>, application: Argument<'a, RtdbSlice> },
    NewStatement { source: Argument<'a, RtdbSlice>, bulk: u32 },
    Commit { operation: u64, asynchronous: u32 },
}

impl<'a> From<Pair<'a, RtdbSlice, RtdbSlice>> for HandleRequest<'a> {
    fn from((name, application): Pair<'a, RtdbSlice, RtdbSlice>) -> Self { Self::OpenSession { name, application } }
}

impl<'a> From<Pair<'a, RtdbSlice, u32>> for HandleRequest<'a> {
    fn from((source, bulk): Pair<'a, RtdbSlice, u32>) -> Self { Self::NewStatement { source, bulk: bulk.value() } }
}

impl<'a> From<Pair<'a, u64, u32>> for HandleRequest<'a> {
    fn from((operation, asynchronous): Pair<'a, u64, u32>) -> Self {
        Self::Commit { operation: operation.value(), asynchronous: asynchronous.value() }
    }
}

#[allow(unsafe_code)]
pub(super) unsafe extern "C" fn handle_request<A: Copy, B: Copy>(
    parent: u64, first: A, second: B, out: *mut u64, error: *mut u64,
) -> i32
where for<'a> HandleRequest<'a>: From<Pair<'a, A, B>> {
    // SAFETY: the table selects the input pair and lends distinct writable slots.
    // Each reader borrows only the supplied spans, once, within this call.
    unsafe {
        call::<crate::RtdbAbi>(error, |handles, scope| {
            let out = scope.argument(out).output()?.write(0);
            match HandleRequest::from((scope.argument(first), scope.argument(second))) {
                HandleRequest::OpenSession { name, application } => open_session(handles, parent, out, || {
                    Ok((text(name.bytes()?)?, text(application.bytes()?)?))
                }),
                HandleRequest::NewStatement { source, bulk } => new_statement(handles, parent, bulk, out, || text(source.bytes()?)),
                HandleRequest::Commit { operation, asynchronous } => session::commit(handles, parent, operation, asynchronous, out),
            }
        })
    }
}

#[forbid(unsafe_code)]
fn open_session<'a>(
    handles: &'static Handles, database: u64, out: &mut u64, names: impl FnOnce() -> crate::Result<(&'a str, &'a str)>,
) -> Answer<()> {
    let database = handles.database(database)?;
    *out = database.0.reads(|| {
        let (db_name, app_name) = names()?;
        session::open(handles, &database.0, db_name, app_name)
    })?;
    Ok(())
}

#[forbid(unsafe_code)]
fn new_statement<'a>(
    handles: &'static Handles, session: u64, bulk: u32, out: &mut u64, source: impl FnOnce() -> crate::Result<&'a str>,
) -> Answer<()> {
    if bulk > 1 {
        return Err(invalid("Only CREATE_APPEND bulk ingest is supported").into());
    }
    let session = handles.session(session)?;
    session.region.reads(|| {
        let statement = statement::StatementHandle::new(Arc::clone(&session), source()?, bulk == 1)?;
        *out = handles.insert(Handle::Statement(statement))?;
        Ok(())
    })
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

pub(super) enum OperationRequest<'a> {
    SessionAction(u32),
    Query(Argument<'a, *mut u64>),
    Update(Argument<'a, *mut i64>),
}

impl<'a> From<Argument<'a, u32>> for OperationRequest<'a> {
    fn from(action: Argument<'a, u32>) -> Self { Self::SessionAction(action.value()) }
}

impl<'a> From<Argument<'a, *mut u64>> for OperationRequest<'a> {
    fn from(cursor: Argument<'a, *mut u64>) -> Self { Self::Query(cursor) }
}

impl<'a> From<Argument<'a, *mut i64>> for OperationRequest<'a> {
    fn from(affected: Argument<'a, *mut i64>) -> Self { Self::Update(affected) }
}

#[forbid(unsafe_code)]
fn query(handles: &'static Handles, statement: u64, operation: u64, out: &mut u64) -> Answer<()> {
    with_statement(handles, statement, operation, |statement, running| {
        statement.session.region.reads(|| {
            *out = handles.insert(Handle::Cursor(statement.query(running.token())?))?;
            Ok(())
        })
    })
}

#[forbid(unsafe_code)]
fn update(handles: &'static Handles, statement: u64, operation: u64, affected: &mut i64) -> Answer<()> {
    with_statement(handles, statement, operation, |statement, running| {
        *affected = statement.session.region.writes(|| statement.update(running.token()))?;
        Ok(())
    })
}

#[allow(unsafe_code)]
pub(super) unsafe extern "C" fn operation_request<A: Copy>(target: u64, operation: u64, argument: A, error: *mut u64) -> i32
where for<'a> OperationRequest<'a>: From<Argument<'a, A>> {
    // SAFETY: the table supplies an action by value or an exclusive result slot
    // distinct from the diagnostic. Initialize each result before lookup.
    unsafe {
        call::<crate::RtdbAbi>(error, |handles, scope| match OperationRequest::from(scope.argument(argument)) {
            OperationRequest::SessionAction(action) => session::action(handles, target, operation, action),
            OperationRequest::Query(cursor) => query(handles, target, operation, cursor.output()?.write(0)),
            OperationRequest::Update(affected) => update(handles, target, operation, affected.output()?.write(-1)),
        })
    }
}
