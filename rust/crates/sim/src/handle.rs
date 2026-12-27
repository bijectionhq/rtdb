//! The caller's end of the link.
use std::{future::Future, pin::pin, sync::Arc, task::{Context, Poll, Waker}, time::Duration};

use async_trait::async_trait;
use rtdb_client_api::{
    AnalyticalReader, ArrowScan, Database, Decision, Feed, Fetched, Follow, JoinRequest, JoinedPage, Pin, RaisedFloor, ReadPage, ReadRequest, Schema, SchemaError, SchemaStatus, SubmitError,
    archive::{ArchiveError, ArchiveRequest, ArchiveSource, Delivery},
    schema::{self, Awaited, SchemaHost},
};
use rtdb_embedded::{Bound, EmbeddedDatabase};
use rtdb_typed_model::{filter::Keyset, submit::Submit};
use {rtdb_value::{coord::{DatabaseId, TimedCut, Version}, error::{Anomaly, Kind, UnavailableKind}, timestamp::Timestamp}, rtdb_domain::scope::ScopeFilter};

use crate::{database::{Lost, Machine}, trace::Call};

/// The simulated database under one authority. A call can be lost on its way, as one to a hosted database can.
#[derive(Clone)]
pub struct SimHandle {
    machine: Arc<Machine>,
    principal: [u8; 32],
    scope: ScopeFilter,
}

fn unavailable(message: &str) -> Anomaly { Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), message) }

impl From<Lost> for Anomaly {
    fn from(lost: Lost) -> Self {
        match lost {
            Lost::Unreachable => unavailable("The simulated database cannot be reached"),
            Lost::Unanswered => unavailable("The simulated database did not answer").with_prior_use_unknown(),
        }
    }
}

impl From<Lost> for SubmitError {
    fn from(lost: Lost) -> Self {
        match lost {
            Lost::Unreachable => Self::NotApplied(lost.into()),
            Lost::Unanswered => Self::Unknown(lost.into()),
        }
    }
}

/// Looks once. No call of an embedded session waits, except one that follows changes.
fn now<F: Future>(call: F) -> Option<F::Output> {
    match pin!(call).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(done) => Some(done),
        Poll::Pending => None,
    }
}

impl SimHandle {
    pub(crate) fn new(machine: Arc<Machine>, principal: [u8; 32], scope: ScopeFilter) -> Self { Self { machine, principal, scope } }

    fn seat(&self, session: &EmbeddedDatabase<Bound>) -> EmbeddedDatabase<Bound> { session.with_authority(self.principal, self.scope.clone()) }

    fn ask<T, E: From<Lost>>(&self, call: Call, work: impl FnOnce(&EmbeddedDatabase<Bound>) -> Option<Result<T, E>>) -> Result<T, E> {
        // A call that waited was dropped, so nobody has its answer.
        self.machine.call(call, |session| work(&self.seat(session)))?.unwrap_or_else(|| Err(Lost::Unanswered.into()))
    }
}

#[async_trait]
impl Database for SimHandle {
    fn id(&self) -> DatabaseId { self.machine.id() }

    async fn submit(&self, request: &Submit) -> Result<Decision, SubmitError> {
        self.ask(Call::Submit, |session| now(session.submit(request)))
    }

    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> { self.ask(Call::Read, |session| now(session.read(request))) }

    async fn query_join(&self, request: &JoinRequest) -> Result<JoinedPage, Anomaly> {
        self.ask(Call::Join, |session| now(session.query_join(request)))
    }

    async fn changes(&self, follow: &Follow) -> Result<Feed, Anomaly> {
        let mut turned = self.machine.turned.subscribe();
        loop {
            // Before the look, so that a turn during it is not missed.
            turned.mark_unchanged();
            if let Some(feed) = self.machine.follow(|session| now(self.seat(session).changes(follow)))? { return feed; }
            turned.changed().await.map_err(|_| Lost::Unreachable)?;
        }
    }

    async fn pin(&self, pin: Pin) -> Result<TimedCut, Anomaly> { self.ask(Call::Pin, |session| now(session.pin(pin))) }

    async fn unpin(&self, id: u64) -> Result<(), Anomaly> { self.ask(Call::Unpin, |session| now(session.unpin(id))) }

    async fn retained_floor(&self) -> Result<Version, Anomaly> { self.ask(Call::RetainedFloor, |session| now(session.retained_floor())) }

    async fn raise_floor(&self, floor: Version) -> Result<RaisedFloor<TimedCut>, Anomaly> {
        self.ask(Call::RaiseFloor, |session| now(session.raise_floor(floor)))
    }

    async fn witnessed_time(&self) -> Result<Timestamp, Anomaly> {
        self.ask(Call::WitnessedTime, |session| now(session.witnessed_time()))
    }

    /// Each look and each step is a call of its own over the link.
    async fn apply_schema(&self, schema: &Schema) -> Result<SchemaStatus, SchemaError> { schema::apply(self, self, schema).await }
}

#[async_trait]
impl SchemaHost for SimHandle {
    fn draw(&self) -> Result<[u8; 16], Anomaly> { self.machine.draw() }

    /// The link can answer the next time. Nothing here builds beside the calls.
    async fn pause(&self, awaited: Awaited, pause: Duration) -> bool {
        match awaited {
            Awaited::Answer => { self.machine.pass(pause); true }
            Awaited::Build => false,
        }
    }
}

#[async_trait]
impl AnalyticalReader for SimHandle {
    /// Each page is a call of its own over the link.
    async fn arrow_page(&self, scan: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly> {
        self.ask(Call::Read, |session| now(session.arrow_page(scan, rows, after)))
    }
}

impl From<Lost> for ArchiveError {
    fn from(_: Lost) -> Self { Self::Unavailable }
}

#[async_trait]
impl ArchiveSource for SimHandle {
    /// The machine stands still while `deliver` runs, so `deliver` may call no [`FaultController`](crate::FaultController) either.
    async fn capture(&self, request: ArchiveRequest, deliver: Delivery<'_>) -> Result<(), ArchiveError> {
        self.ask(Call::Archive, |session| now(session.capture(request, deliver)))
    }
}

#[test]
fn a_call_that_waits_has_no_immediate_answer() {
    assert_eq!(now(std::future::ready(7)), Some(7));
    assert_eq!(now(std::future::pending::<u8>()), None);
}
