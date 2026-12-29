//! Safe operations selected by the ABI table for handle calls and database requests.
#![forbid(unsafe_code)]

use std::sync::Arc;
use arrow_schema::ffi::FFI_ArrowSchema;
use prost::Message;
use crate::boundary::{Argument, Output};
use crate::{RtdbSlice, durable, errors, fault::{Answer, Fault}, handles::{self, Handle, Handles}, invalid, message, wire};

pub(super) type Request = fn(&'static Handles, Arc<durable::Durable>, &[u8]) -> Answer<u64>;

pub(super) trait DatabaseRequest {
    const RUN: Request;
}

/// Resolve the non-buffer argument before the ABI borrows the caller's span.
pub(super) trait DatabaseSlot {
    type First: Copy;
    type Second: Copy;
    type Context;
    fn resolve<'a>(
        handles: &'static Handles, first: Argument<'a, Self::First>, second: Argument<'a, Self::Second>,
    ) -> Answer<(Self::Context, Argument<'a, RtdbSlice>)>;
    const EXECUTE: fn(&'static Handles, Self::Context, &[u8]) -> Answer<u64>;
}

impl<T: DatabaseRequest> DatabaseSlot for T {
    type First = u64;
    type Second = RtdbSlice;
    type Context = Arc<durable::Durable>;

    fn resolve<'a>(
        handles: &'static Handles, database: Argument<'a, u64>, request: Argument<'a, RtdbSlice>,
    ) -> Answer<(Self::Context, Argument<'a, RtdbSlice>)> {
        Ok((handles.durable(database.value())?, request))
    }

    const EXECUTE: Request = T::RUN;
}

#[cfg(feature = "ephemeral")]
pub(super) enum OpenEphemeral {}
#[cfg(feature = "ephemeral")]
impl DatabaseSlot for OpenEphemeral {
    type First = RtdbSlice;
    type Second = usize;
    type Context = usize;

    fn resolve<'a>(
        _: &'static Handles, name: Argument<'a, RtdbSlice>, memory_bytes: Argument<'a, usize>,
    ) -> Answer<(usize, Argument<'a, RtdbSlice>)> {
        Ok((memory_bytes.value(), name))
    }

    const EXECUTE: fn(&'static Handles, usize, &[u8]) -> Answer<u64> = |handles, memory_bytes, name| {
        let region = crate::region::EmbeddedRegion::open_ephemeral(crate::text(name)?, memory_bytes)?;
        Ok(handles.insert(Handle::Database(Arc::new(crate::region::DatabaseHandle(region))))?)
    };
}

pub(super) enum Drive {}
impl DatabaseRequest for Drive {
    const RUN: Request = |_, database, bytes| {
        let request = wire::DriveRequest::decode(bytes)
            .map_err(|cause| invalid(format!("Malformed DriveRequest: {cause}")))?;
        database.drive(&request)
    };
}

pub(super) enum OpenWrite {}
impl DatabaseRequest for OpenWrite {
    const RUN: Request = |handles, database, bytes| {
        Ok(handles.insert(Handle::Write(durable::Write::open(database, bytes)?))?)
    };
}

pub(super) enum Query {}
impl DatabaseRequest for Query {
    const RUN: Request = |handles, database, bytes| {
        Ok(handles.insert(Handle::TypedCursor(durable::TypedCursor::open(database, bytes)?))?)
    };
}

#[cfg(feature = "sql")]
pub(super) enum SqlQuery {}
#[cfg(feature = "sql")]
impl DatabaseRequest for SqlQuery {
    const RUN: Request = |handles, database, bytes| {
        let query = crate::directory_sql::parse(crate::text(bytes)?, database.memory())?;
        let cursor = durable::TypedCursor::read(database, query, None)?;
        Ok(handles.insert(Handle::TypedCursor(cursor))?)
    };
}

pub(super) enum Action<'a> {
    WriteChange(Argument<'a, RtdbSlice>),
    #[cfg(feature = "ephemeral")]
    SetSql(Argument<'a, RtdbSlice>),
    #[cfg(feature = "ephemeral")]
    Prepare(u64),
}

/// The table selects the constructor even when two slots have the same signature.
pub(super) trait ActionSlot {
    type Argument: Copy;
    fn action(argument: Argument<'_, Self::Argument>) -> Action<'_>;
}

pub(super) enum WriteChange {}
impl ActionSlot for WriteChange {
    type Argument = RtdbSlice;
    fn action(argument: Argument<'_, RtdbSlice>) -> Action<'_> { Action::WriteChange(argument) }
}

#[cfg(feature = "ephemeral")]
pub(super) enum SetSql {}
#[cfg(feature = "ephemeral")]
impl ActionSlot for SetSql {
    type Argument = RtdbSlice;
    fn action(argument: Argument<'_, RtdbSlice>) -> Action<'_> { Action::SetSql(argument) }
}

#[cfg(feature = "ephemeral")]
pub(super) enum Prepare {}
#[cfg(feature = "ephemeral")]
impl ActionSlot for Prepare {
    type Argument = u64;
    fn action(argument: Argument<'_, u64>) -> Action<'_> { Action::Prepare(argument.value()) }
}

pub(super) fn write_change<'a>(handles: &'static Handles, write: u64, read: impl FnOnce() -> crate::Result<&'a [u8]>) -> Answer<()> {
    handles.write(write)?.change(read()?)
}

#[cfg(feature = "ephemeral")]
pub(super) fn set_sql<'a>(handles: &'static Handles, statement: u64, read: impl FnOnce() -> crate::Result<&'a [u8]>) -> Answer<()> {
    let statement = handles.statement(statement)?;
    statement.session.region.reads(|| Ok(statement.replace_source(crate::text(read()?)?, false)?))
}

pub(super) type Operation<R> = fn(&'static Handles, u64) -> Answer<R>;

/// The result type selects the output slot, with unit for actions.
pub(super) trait HandleCall<R> {
    const RUN: Operation<R>;
}

pub(super) trait HandleResult<R> {
    fn deliver(handles: &'static Handles, handle: u64, out: Output<'_, R>) -> Answer<()>;
}

impl<A: HandleCall<R>, R: HandleOutput> HandleResult<R> for A {
    fn deliver(handles: &'static Handles, handle: u64, out: Output<'_, R>) -> Answer<()> {
        let out = out.write(R::EMPTY);
        *out = (A::RUN)(handles, handle)?;
        Ok(())
    }
}

pub(super) enum CursorSchema {}
impl HandleResult<FFI_ArrowSchema> for CursorSchema {
    fn deliver(handles: &'static Handles, cursor: u64, out: Output<'_, FFI_ArrowSchema>) -> Answer<()> {
        let out = out.empty_schema()?;
        crate::deliver_cursor_schema(handles.any_cursor(cursor)?, out)
    }
}

pub(super) trait HandleOutput: Copy {
    const EMPTY: Self;
}

impl HandleOutput for u64 {
    const EMPTY: Self = 0;
}

impl HandleOutput for RtdbSlice {
    const EMPTY: Self = Self { data: std::ptr::null(), length: 0 };
}

/// The caller keeps the handle live while reading the view.
/// The emergency diagnostic has static storage.
fn byte_view(bytes: &[u8]) -> RtdbSlice {
    RtdbSlice { data: bytes.as_ptr(), length: bytes.len() }
}

pub(super) enum ReadBytes {}
impl HandleCall<RtdbSlice> for ReadBytes {
    const RUN: Operation<RtdbSlice> = |handles, handle| {
        let Handle::Bytes(bytes) = handles.get(handle)? else {
            return Err(Fault::refused(errors::WRONG_HANDLE, "Expected a byte value handle"));
        };
        Ok(byte_view(bytes.value.as_ref()))
    };
}

pub(super) enum ErrorBytes {}
impl HandleCall<RtdbSlice> for ErrorBytes {
    const RUN: Operation<RtdbSlice> = |handles, handle| {
        if handle == 1 { return Ok(byte_view(handles::emergency_error_bytes())); }
        let Handle::Error(diagnostic) = handles.any(handle)? else {
            return Err(Fault::refused(errors::WRONG_HANDLE, "Expected an error handle"));
        };
        Ok(byte_view(diagnostic.wire.as_ref()))
    };
}

pub(super) enum Release {}
impl HandleCall<()> for Release {
    const RUN: Operation<()> = Handles::release;
}

pub(super) enum Close {}
impl HandleCall<()> for Close {
    const RUN: Operation<()> = Handles::close;
}

pub(super) enum Cancel {}
impl HandleCall<()> for Cancel {
    const RUN: Operation<()> = Handles::cancel;
}

pub(super) enum CursorConsumerError {}
impl HandleCall<()> for CursorConsumerError {
    const RUN: Operation<()> = Handles::cursor_consumer_error;
}

pub(super) enum Retain {}
impl HandleCall<u64> for Retain {
    const RUN: Operation<u64> = Handles::retain;
}

pub(super) enum WriteCommit {}
impl HandleCall<u64> for WriteCommit {
    const RUN: Operation<u64> = |handles, write| handles.write(write)?.commit();
}

pub(super) enum CommitSettle {}
impl HandleCall<u64> for CommitSettle {
    const RUN: Operation<u64> = |handles, write| handles.write(write)?.settle();
}

pub(super) enum DatabaseStatus {}
impl HandleCall<u64> for DatabaseStatus {
    const RUN: Operation<u64> = |handles, database| {
        match handles.get(database)? {
            #[cfg(feature = "ephemeral")]
            Handle::Database(value) => {
                let region = &value.0;
                message(handles, &region.reads(|| Ok(region.status()?))?, region.memory(), region.standing())
            }
            Handle::Durable(value) => message(handles, &value.0.status()?, value.0.memory(), value.0.standing()),
            _ => Err(Fault::refused(errors::WRONG_HANDLE, "Expected a database")),
        }
    };
}
