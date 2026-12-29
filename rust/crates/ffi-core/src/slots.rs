//! Operations selected by the ABI table for calls with one handle and no other input.
#![forbid(unsafe_code)]

use crate::{errors, fault::{Answer, Fault}, handles::{Handle, Handles}, message};

pub(super) type Operation<R> = fn(&'static Handles, u64) -> Answer<R>;

/// The result type selects whether the ABI needs a handle output slot.
pub(super) trait HandleCall<R> {
    const RUN: Operation<R>;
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
