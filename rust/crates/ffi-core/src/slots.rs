//! Safe operations selected by the ABI table for handle calls and database requests.
#![forbid(unsafe_code)]

use std::sync::Arc;
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::ffi::FFI_ArrowSchema;
use prost::Message;
use crate::boundary::Argument;
use crate::{RtdbSlice, durable, errors, fault::{Answer, Fault}, handles::{self, Handle, Handles}, invalid, message, wire};

pub(super) type Request = fn(&'static Handles, Arc<durable::Durable>, &[u8]) -> Answer<u64>;

pub(super) trait DatabaseRequest {
    const RUN: Request;
}

/// Each slot consumes the original arguments together, within one table call.
pub(super) trait Slot<Args> {
    fn invoke(handles: &'static Handles, args: Args) -> Answer<()>;
}

pub(super) type Three<'a, A, B, C> = Argument<'a, (A, B, C)>;
pub(super) type Four<'a, A, B, C, D> = Argument<'a, (A, B, C, D)>;

type DatabaseArgs<'a> = Three<'a, u64, RtdbSlice, *mut u64>;

impl<'a, T: DatabaseRequest> Slot<DatabaseArgs<'a>> for T {
    fn invoke(handles: &'static Handles, args: DatabaseArgs<'a>) -> Answer<()> {
        let (database, request, out) = args.split();
        let out = out.output()?.write(0);
        let database = handles.durable(database.value())?;
        *out = (T::RUN)(handles, database, request.bytes()?)?;
        Ok(())
    }
}

type OpenArgs<'a> = Four<'a, RtdbSlice, *const crate::RtdbKeystore, usize, *mut u64>;

pub(super) enum OpenDirectory {}
impl<'a> Slot<OpenArgs<'a>> for OpenDirectory {
    fn invoke(handles: &'static Handles, args: OpenArgs<'a>) -> Answer<()> {
        let (config, keystore, memory, out) = args.split();
        // Adopt first so every later refusal releases the host context.
        let keys = crate::keystore::Bridge::adopt(keystore)?;
        let out = out.output()?.write(0);
        let config = wire::OpenConfig::decode(config.bytes()?)
            .map_err(|cause| invalid(format!("Malformed OpenConfig: {cause}")))?;
        *out = durable::Durable::open(handles, &config, keys, memory.value())?;
        Ok(())
    }
}

#[cfg(feature = "ephemeral")]
pub(super) enum OpenEphemeral {}
#[cfg(feature = "ephemeral")]
impl<'a> Slot<Three<'a, RtdbSlice, usize, *mut u64>> for OpenEphemeral {
    fn invoke(handles: &'static Handles, args: Three<'a, RtdbSlice, usize, *mut u64>) -> Answer<()> {
        let (name, memory, out) = args.split();
        let out = out.output()?.write(0);
        let region = crate::region::EmbeddedRegion::open_ephemeral(crate::text(name.bytes()?)?, memory.value())?;
        *out = handles.insert(Handle::Database(Arc::new(crate::region::DatabaseHandle(region))))?;
        Ok(())
    }
}

type WriteArgs<'a> = Four<'a, u64, RtdbSlice, *const FFI_ArrowArray, *const FFI_ArrowSchema>;

pub(super) enum WriteRows {}
impl<'a> Slot<WriteArgs<'a>> for WriteRows {
    fn invoke(handles: &'static Handles, args: WriteArgs<'a>) -> Answer<()> {
        let (write, table, inputs) = args.write_args();
        let write = handles.write(write)?;
        let rows = inputs.import(write.durable().memory())?;
        rows.write_to(&write, crate::text(table.bytes()?)?)
    }
}

type BatchArgs<'a> = Four<'a, u64, *mut FFI_ArrowArray, *mut FFI_ArrowSchema, *mut u32>;
type ArrayArgs<'a> = Three<'a, u64, *mut FFI_ArrowArray, *mut u32>;

pub(super) enum CursorNext {}
impl<'a> Slot<BatchArgs<'a>> for CursorNext {
    fn invoke(handles: &'static Handles, args: BatchArgs<'a>) -> Answer<()> {
        let (cursor, array, schema, present) = args.split();
        let present = present.output()?.write(0);
        crate::deliver_cursor_batch(handles, cursor.value(), array.output()?, Some(schema.output()?), present)
    }
}

impl<'a> Slot<ArrayArgs<'a>> for CursorNext {
    fn invoke(handles: &'static Handles, args: ArrayArgs<'a>) -> Answer<()> {
        let (cursor, array, present) = args.split();
        let present = present.output()?.write(0);
        crate::deliver_cursor_batch(handles, cursor.value(), array.output()?, None, present)
    }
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

/// The table selects the operation. Only that operation projects its call-bound argument.
pub(super) trait HandleSlot<T> {
    fn invoke(handles: &'static Handles, handle: u64, argument: Argument<'_, T>) -> Answer<()>;
}

pub(super) enum WriteChange {}
impl HandleSlot<RtdbSlice> for WriteChange {
    fn invoke(handles: &'static Handles, write: u64, span: Argument<'_, RtdbSlice>) -> Answer<()> {
        handles.write(write)?.change(span.bytes()?)
    }
}

#[cfg(feature = "ephemeral")]
pub(super) enum SetSql {}
#[cfg(feature = "ephemeral")]
impl HandleSlot<RtdbSlice> for SetSql {
    fn invoke(handles: &'static Handles, statement: u64, span: Argument<'_, RtdbSlice>) -> Answer<()> {
        let statement = handles.statement(statement)?;
        statement.session.region.reads(|| Ok(statement.replace_source(crate::text(span.bytes()?)?, false)?))
    }
}

#[cfg(feature = "ephemeral")]
pub(super) enum Prepare {}
#[cfg(feature = "ephemeral")]
impl HandleSlot<u64> for Prepare {
    fn invoke(handles: &'static Handles, statement: u64, operation: Argument<'_, u64>) -> Answer<()> {
        crate::sql::statement_prepare(handles, statement, operation.value())
    }
}

pub(super) type Operation<R> = fn(&'static Handles, u64) -> Answer<R>;

/// The result type selects the output slot, with unit for actions.
pub(super) trait HandleCall<R> {
    const RUN: Operation<R>;
}

impl<A: HandleCall<R>, R: HandleOutput> HandleSlot<*mut R> for A {
    fn invoke(handles: &'static Handles, handle: u64, out: Argument<'_, *mut R>) -> Answer<()> {
        let out = out.output()?.write(R::EMPTY);
        *out = (A::RUN)(handles, handle)?;
        Ok(())
    }
}

pub(super) enum CursorSchema {}
impl HandleSlot<*mut FFI_ArrowSchema> for CursorSchema {
    fn invoke(handles: &'static Handles, cursor: u64, out: Argument<'_, *mut FFI_ArrowSchema>) -> Answer<()> {
        let out = out.output()?.empty_schema()?;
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
