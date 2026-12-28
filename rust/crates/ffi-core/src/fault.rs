//! What a slot that is not done answers, and when that stops a database.
#![forbid(unsafe_code)]

use std::{panic::{AssertUnwindSafe, catch_unwind}, sync::atomic::{AtomicBool, Ordering}};
use rtdb_adapter_api::{v1::tables as data, typed};
use rtdb_typed_model::submit::Refusal;
use {rtdb_storage_encoding::coord::DatabaseId, rtdb_value::error::{Anomaly, AnomalyCategory, Code, InterruptedKind, Kind, OutcomeEffect, Wording}, rtdb_domain::retry_identity::RetryIdentity};
use crate::errors;

pub(crate) type Answer<T> = std::result::Result<T, Fault>;

#[repr(i32)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Status {
    /// Nothing changed, and the request is the cause.
    Refused = 1,
    /// The effect may hold. The database it was asked of has stopped.
    Unknown = 2,
    /// Nothing changed, and the request is not the cause.
    Failed = 3,
}

/// What a write that is not done tells beside its error.
#[derive(Debug, Default)]
pub(crate) struct Detail {
    pub refusal: Option<data::Refusal>,
    pub settlement_key: Option<data::RetryKey>,
}

#[derive(Debug)]
pub(crate) struct Fault {
    pub status: Status,
    pub anomaly: Box<Anomaly>,
    pub detail: Option<Box<Detail>>,
}

impl Fault {
    pub(crate) fn refused(code: Code, message: impl Wording) -> Self { Self::of(Status::Refused, Anomaly::from_code(code, message)) }
    pub(crate) fn failed(code: Code, message: impl Wording) -> Self { Self::of(Status::Failed, Anomaly::from_code(code, message)) }
    pub(crate) fn unknown(code: Code, message: impl Wording) -> Self { Self::of(Status::Unknown, Anomaly::from_code(code, message)) }
    fn of(status: Status, anomaly: Anomaly) -> Self { Self { status, anomaly: Box::new(anomaly), detail: None } }

    pub(crate) fn rejected(rejection: &rtdb_client_api::Rejection) -> Self {
        use rtdb_wire::error::v1::{Error, ErrorDiagnostics, KeyState};
        let effect = data::refusal::Effect::NotApplied as i32;
        let error = Error {
            kind: rejection.class() as i32,
            key_state: if rejection.key_occupied() { KeyState::Occupied } else { KeyState::Unspecified }.into(),
            diagnostics: Some(ErrorDiagnostics { effect, ..Default::default() }),
            ..Default::default()
        };
        let refusal = data::Refusal { error: Some(error), effect, ..Default::default() };
        let detail = Detail { refusal: Some(refusal), settlement_key: None };
        Self { detail: Some(Box::new(detail)), ..Self::refused(errors::WRITE_REFUSED, "The database refused the write") }
    }

    /// The refusal of a write by the database `id`.
    pub(crate) fn judged(id: DatabaseId, refusal: &Refusal) -> Self {
        let reason = typed::submit_refusal_to_wire(id, refusal);
        // An earlier request under an expired key may have been applied. This one was not.
        let effect = match refusal {
            Refusal::KeyExpired => data::RefusalEffect::MayHaveApplied,
            _ => data::RefusalEffect::NotApplied,
        };
        let detail = Detail { refusal: Some(data::Refusal::new(reason, effect)), settlement_key: None };
        Self { detail: Some(Box::new(detail)), ..Self::refused(errors::WRITE_REFUSED, "The database refused the write") }
    }

    /// The caller settles this end under `key`.
    pub(crate) fn settled_by(self, key: &RetryIdentity) -> Self {
        let detail = Detail { settlement_key: Some(typed::retry_key_to_wire(key)), ..Detail::default() };
        Self { detail: Some(Box::new(detail)), ..self }
    }

    /// A call died in the middle. Nobody knows what it left behind.
    fn died(&self) -> bool { self.anomaly.code == errors::PANIC || self.anomaly.code == errors::TASK }
}

impl Fault {
    /// The end of a call that may have committed.
    pub(crate) fn of_write(anomaly: Anomaly) -> Self {
        if anomaly.effect() == OutcomeEffect::MayHaveApplied { Self::of(Status::Unknown, anomaly) } else { anomaly.into() }
    }
}

/// The end of a call that wrote nothing.
impl From<Anomaly> for Fault {
    fn from(anomaly: Anomaly) -> Self {
        let status = match anomaly.category() {
            AnomalyCategory::Unavailable | AnomalyCategory::Fault => Status::Failed,
            AnomalyCategory::Interrupted if anomaly.kind == Kind::Interrupted(InterruptedKind::CompletionUnknown) => Status::Failed,
            _ => Status::Refused,
        };
        Self::of(status, anomaly)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Effect { Reads, Writes }

/// Whether an open database still answers. It stops for good.
#[derive(Debug, Default)]
pub(crate) struct Standing(AtomicBool);

impl Standing {
    pub(crate) fn check(&self) -> Answer<()> {
        if self.0.load(Ordering::Acquire) {
            return Err(Fault::failed(errors::SESSION_STOPPED, "The database has stopped: close it, and open it again"));
        }
        Ok(())
    }

    /// Runs one call. A write that may have happened stops the database, and so does a call that died.
    pub(crate) fn guard<T>(&self, effect: Effect, act: impl FnOnce() -> Answer<T>) -> Answer<T> {
        self.check()?;
        let answer = catch_unwind(AssertUnwindSafe(act))
            .unwrap_or_else(|_| Err(Fault::failed(errors::PANIC, "A native call panicked")));
        answer.map_err(|fault| {
            let died = fault.died();
            let fault = if died && effect == Effect::Writes { Fault { status: Status::Unknown, ..fault } } else { fault };
            if died || fault.status == Status::Unknown { self.0.store(true, Ordering::Release); }
            fault
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::ending::WriteState;
    use super::*;

    #[test]
    fn only_a_doubted_write_or_a_dead_call_stops_a_database() {
        let refused = || Fault::from(super::super::invalid("no"));
        let cancelled = || super::super::cancelled_at(WriteState::MaybeHeld);
        for (effect, fault, status, stops) in [
            (Effect::Reads, refused(), Status::Refused, false),
            (Effect::Writes, refused(), Status::Refused, false),
            (Effect::Writes, Fault::from(cancelled()), Status::Refused, false),
            (Effect::Writes, Fault::of_write(cancelled()), Status::Unknown, true),
            (Effect::Writes, Fault::of_write(super::super::cancelled()), Status::Refused, false),
            (Effect::Writes, Fault::failed(errors::STORAGE, "no"), Status::Failed, false),
            (Effect::Reads, Fault::failed(errors::STORAGE, "no"), Status::Failed, false),
            (Effect::Reads, Fault::failed(errors::PANIC, "no"), Status::Failed, true),
            (Effect::Writes, Fault::failed(errors::PANIC, "no"), Status::Unknown, true),
        ] {
            let standing = Standing::default();
            assert_eq!(standing.guard(effect, || Err::<(), _>(fault)).unwrap_err().status, status);
            let after = standing.guard(Effect::Reads, || Ok(()));
            assert_eq!(after.err().map(|fault| fault.anomaly.code), stops.then_some(errors::SESSION_STOPPED));
        }
    }

    #[test]
    fn a_panic_is_unknown_only_where_the_call_writes() {
        for (effect, status) in [(Effect::Reads, Status::Failed), (Effect::Writes, Status::Unknown)] {
            let standing = Standing::default();
            assert_eq!(standing.guard(effect, || -> Answer<()> { panic!("on purpose") }).unwrap_err().status, status);
            assert!(standing.check().is_err());
        }
    }
}
