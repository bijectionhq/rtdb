//! The SQL slots of the table: sessions, operations and statements of an ephemeral database.
//!
//! A null, zero-length configuration span omits a message.
//! A non-null empty span supplies an empty protobuf message.

#![forbid(unsafe_code)]

mod session;
mod settings;

use std::{mem::MaybeUninit, sync::Arc};
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use crate::{RtdbSlice, arrow, boundary::{Argument, Rows}, calls::Running, fault::Answer, handles::{Handle, Handles}, invalid, statement, text};
use crate::slots::{Four, HandleSlot, Slot, Three};

pub(super) enum OpenSession {}
impl<'a> Slot<Four<'a, u64, RtdbSlice, RtdbSlice, *mut u64>> for OpenSession {
    fn invoke(handles: &'static Handles, args: Four<'a, u64, RtdbSlice, RtdbSlice, *mut u64>) -> Answer<()> {
        let (database, name, application, out) = args.split();
        let out = out.output()?.write(0);
        let database = handles.database(database.value())?;
        *out = database.0.reads(|| {
            session::open(handles, &database.0, text(name.bytes()?)?, text(application.bytes()?)?)
        })?;
        Ok(())
    }
}

pub(super) enum NewStatement {}
impl<'a> Slot<Four<'a, u64, RtdbSlice, u32, *mut u64>> for NewStatement {
    fn invoke(handles: &'static Handles, args: Four<'a, u64, RtdbSlice, u32, *mut u64>) -> Answer<()> {
        let (session, source, bulk, out) = args.split();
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
impl<'a> Slot<Four<'a, u64, u64, u32, *mut u64>> for Commit {
    fn invoke(handles: &'static Handles, args: Four<'a, u64, u64, u32, *mut u64>) -> Answer<()> {
        let (session, operation, asynchronous, out) = args.split();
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

fn with_statement(
    handles: &'static Handles, statement: u64, operation: u64,
    work: impl FnOnce(&Arc<statement::StatementHandle>, &Running) -> Answer<()>,
) -> Answer<()> {
    let statement = handles.statement(statement)?;
    let token = handles.cancellation(operation, &statement.session)?;
    let running = statement.session.region.calls().enter(&token, &statement.session, Some(&statement));
    work(&statement, &running)
}

pub(super) enum Prepare {}
impl HandleSlot<u64> for Prepare {
    fn invoke(handles: &'static Handles, statement: u64, operation: Argument<'_, u64>) -> Answer<()> {
        with_statement(handles, statement, operation.value(), |statement, running| {
            statement.session.region.reads(|| Ok(statement.prepare(running.token())?))
        })
    }
}

fn bind(handles: &'static Handles, (statement, inputs): (u64, Rows<'_, '_>)) -> Answer<()> {
    let statement = handles.statement(statement)?;
    statement.session.region.reads(|| {
        let arguments = inputs.import(statement.session.region.memory())?.into_arguments()?;
        Ok(statement.bind(arguments)?)
    })
}

type Borrowed<'a> = Three<'a, u64, *const FFI_ArrowArray, *const FFI_ArrowSchema>;
type Retained<'a> = Three<'a, u64, *mut FFI_ArrowArray, *mut FFI_ArrowSchema>;

pub(super) enum Bind {}
impl<'a> Slot<Borrowed<'a>> for Bind {
    fn invoke(handles: &'static Handles, args: Borrowed<'a>) -> Answer<()> {
        bind(handles, args.bind_args())
    }
}

impl<'a> Slot<Retained<'a>> for Bind {
    fn invoke(handles: &'static Handles, args: Retained<'a>) -> Answer<()> {
        bind(handles, args.bind_args())
    }
}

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

pub(super) enum Configure {}
impl<'a> Slot<Four<'a, u64, u64, RtdbSlice, RtdbSlice>> for Configure {
    fn invoke(handles: &'static Handles, args: Four<'a, u64, u64, RtdbSlice, RtdbSlice>) -> Answer<()> {
        let (session, operation, settings, characteristics) = args.split();
        session::configure_request(handles, session.value(), operation.value(), || {
            Ok(session::Configuration {
                settings: settings.optional_bytes()?,
                characteristics: characteristics.optional_bytes()?,
            })
        })
    }
}

type DescribeArgs<'a, T> = Four<'a, u64, u64, T, *mut FFI_ArrowSchema>;

pub(super) enum Describe {}
impl<'a> Slot<DescribeArgs<'a, u32>> for Describe {
    fn invoke(handles: &'static Handles, args: DescribeArgs<'a, u32>) -> Answer<()> {
        let (statement, operation, flag, out) = args.split();
        let out = out.output()?.empty_schema()?;
        deliver_schema(handles, statement.value(), operation.value(), out, |statement, running| {
            statement.schema(flag.value() != 0, running.token())
        })
    }
}

pub(super) enum DescribeWithParameters {}
impl<'a> Slot<DescribeArgs<'a, *const FFI_ArrowSchema>> for DescribeWithParameters {
    fn invoke(handles: &'static Handles, args: DescribeArgs<'a, *const FFI_ArrowSchema>) -> Answer<()> {
        let (statement, operation, parameters, out) = args.split();
        if parameters.aliases(&out) {
            return Err(invalid("Parameter and output schemas must be distinct").into());
        }
        let out = out.output()?.empty_schema()?;
        let parameters = arrow::ParameterInput::new(parameters)?;
        deliver_schema(handles, statement.value(), operation.value(), out, |statement, running| {
            let types = parameters.read_types(statement.session.region.memory())?;
            statement.schema_with_types(false, Some(types), running.token())
        })
    }
}

pub(super) enum SessionAction {}
impl<'a> Slot<Three<'a, u64, u64, u32>> for SessionAction {
    fn invoke(handles: &'static Handles, args: Three<'a, u64, u64, u32>) -> Answer<()> {
        let (session, operation, action) = args.split();
        session::action(handles, session.value(), operation.value(), action.value())
    }
}

pub(super) enum Query {}
impl<'a> Slot<Three<'a, u64, u64, *mut u64>> for Query {
    fn invoke(handles: &'static Handles, args: Three<'a, u64, u64, *mut u64>) -> Answer<()> {
        let (statement, operation, cursor) = args.split();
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
impl<'a> Slot<Three<'a, u64, u64, *mut i64>> for Update {
    fn invoke(handles: &'static Handles, args: Three<'a, u64, u64, *mut i64>) -> Answer<()> {
        let (statement, operation, affected) = args.split();
        let affected = affected.output()?.write(-1);
        with_statement(handles, statement.value(), operation.value(), |statement, running| {
            *affected = statement.session.region.writes(|| statement.update(running.token()))?;
            Ok(())
        })
    }
}
