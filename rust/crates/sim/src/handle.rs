//! The caller's end of the link.
use std::{future::Future, pin::pin, sync::Arc, task::{Context, Poll, Waker}, time::Duration};

use async_trait::async_trait;
use rtdb_client_api::{
    AnalyticalReader, ArrowScan, Database, Decision, Feed, Fetched, Follow, PinStore, RaisedFloor, ReadPage, ReadRequest, Schema, SchemaError, SchemaStatus, SubmitError,
    schema::{self, Awaited, SchemaHost},
};
use rtdb_embedded::EmbeddedDatabase;
use rtdb_read::filter::Keyset;
use rtdb_submit::submit::Submit;
use {rtdb_storage_encoding::coord::{DatabaseId, Version}, rtdb_value::{error::{Anomaly, Kind, UnavailableKind}, timestamp::Timestamp}, rtdb_domain::scope::ScopeFilter};

use crate::{database::{Machine, OWNER, SimDatabase}, link::{self, Lost}, trace::Call};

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
        if link::prior_use_unknown(lost) {
            unavailable("The simulated database did not answer").with_prior_use_unknown()
        } else {
            unavailable("The simulated database cannot be reached")
        }
    }
}

impl From<Lost> for SubmitError {
    fn from(lost: Lost) -> Self {
        if link::prior_use_unknown(lost) { Self::Unknown(lost.into()) } else { Self::NotApplied(lost.into()) }
    }
}

/// Looks once. No call of an embedded session waits, except one that follows changes.
fn now<F: Future>(call: F) -> Option<F::Output> {
    match pin!(call).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(done) => Some(done),
        Poll::Pending => None,
    }
}

impl SimDatabase {
    /// The database under an authority over all of it.
    pub fn handle(&self) -> SimHandle { self.handle_as(OWNER, ScopeFilter::Database) }

    /// The database under another authority, which the caller has established.
    pub fn handle_as(&self, principal: [u8; 32], scope: ScopeFilter) -> SimHandle {
        SimHandle { machine: self.machine.clone(), principal, scope }
    }
}

impl SimHandle {
    fn seat(&self, session: &EmbeddedDatabase) -> EmbeddedDatabase { session.with_authority(self.principal, self.scope.clone()) }

    fn ask<T, E: From<Lost>>(&self, call: Call, work: impl FnOnce(&EmbeddedDatabase) -> Option<Result<T, E>>) -> Result<T, E> {
        self.machine.call(call, |session| work(&self.seat(session)))?
    }
}

#[async_trait]
impl Database for SimHandle {
    fn id(&self) -> DatabaseId { self.machine.id() }

    async fn submit(&self, request: &Submit) -> Result<Decision, SubmitError> {
        self.ask(Call::Submit, |session| now(session.submit(request)))
    }

    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> { self.ask(Call::Read, |session| now(session.read(request))) }

    async fn changes(&self, follow: &Follow) -> Result<Feed, Anomaly> {
        let mut turned = self.machine.turned.subscribe();
        loop {
            // Before the look, so that a turn during it is not missed.
            turned.mark_unchanged();
            if let Some(feed) = self.machine.follow(|session| now(self.seat(session).changes(follow)))? { return feed; }
            turned.changed().await.map_err(|_| Lost::Unreachable)?;
        }
    }

    fn history_pins(self: Arc<Self>) -> Result<Arc<dyn PinStore>, Anomaly> { Ok(self) }

    async fn retained_floor(&self) -> Result<Version, Anomaly> { self.ask(Call::RetainedFloor, |session| now(session.retained_floor())) }

    async fn raise_floor(&self, floor: Version) -> Result<RaisedFloor<rtdb_client_api::Cut>, Anomaly> {
        self.ask(Call::RaiseFloor, |session| now(session.raise_floor(floor)))
    }

    async fn witnessed_time(&self) -> Result<Timestamp, Anomaly> {
        self.ask(Call::WitnessedTime, |session| now(session.witnessed_time()))
    }

    /// Each look and each step is a call of its own over the link.
    async fn apply_schema(&self, schema: &Schema) -> Result<SchemaStatus, SchemaError> { schema::apply(self, self, schema).await }
}

#[async_trait]
impl PinStore for SimHandle {
    fn database(&self) -> DatabaseId { self.id() }

    fn fresh_id(&self) -> Result<u64, Anomaly> {
        Ok(link::pin_id(u128::from_le_bytes(self.machine.draw()?)))
    }

    async fn place(&self, pin: rtdb_client_api::Pin) -> Result<rtdb_client_api::Cut, Anomaly> {
        self.ask(Call::Pin, |session| now(session.place(pin)))
    }

    async fn release(&self, id: u64) -> Result<(), Anomaly> {
        self.ask(Call::Unpin, |session| now(session.release(id)))
    }

    fn release_on_drop(self: Arc<Self>, id: u64) { let _ = now(self.release(id)); }
}

#[async_trait]
impl SchemaHost for SimHandle {
    fn draw(&self) -> Result<[u8; 16], Anomaly> { self.machine.draw() }

    /// The link can answer the next time. Nothing here builds beside the calls.
    async fn pause(&self, awaited: Awaited, pause: Duration) -> bool {
        let retry = link::retry_after_pause(awaited);
        if retry { self.machine.pass(pause); }
        retry
    }
}

#[async_trait]
impl AnalyticalReader for SimHandle {
    /// Each page is a call of its own over the link.
    async fn arrow_page(&self, scan: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly> {
        self.ask(Call::Read, |session| now(session.arrow_page(scan, rows, after)))
    }
}

#[test]
fn an_immediate_call_drops_a_self_waking_future_after_one_poll() {
    use std::{cell::Cell, future::poll_fn, rc::Rc};

    assert_eq!(now(std::future::ready(7)), Some(7));
    let polls = Rc::new(Cell::new(0));
    let count = polls.clone();
    let call = poll_fn(move |cx| {
        count.set(count.get() + 1);
        if count.get() == 1 {
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(7)
        }
    });
    assert_eq!(now(call), None);
    assert_eq!(Rc::try_unwrap(polls).unwrap().get(), 1);
}
