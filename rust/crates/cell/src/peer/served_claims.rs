//! Who keeps the served claims of a process that writes nothing (residual R-04a of premise X-4, premise X-23).
//!
//! A read follower and an analytical reader serve positions of unended tails and may write no log, so they ask a node of
//! their pool to keep each claim in its own served log ([`rtdb_log::served`]). The request is authenticated by the
//! reader's own certificate. The node decides from its registers and the head it reads itself
//! ([`rtdb_log::PoolLog::keep_for_reader`]).

use std::sync::Arc;
use std::time::Duration;

use {futures::future::BoxFuture, logkeeper_contract::{Lsn, SegmentId}};
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::{Membership, PoolView, WriterPeer}};
use rtdb_cell_registers::records::ControlRecords;
use rtdb_log::served::PoolClaims;
use rtdb_store::register::{Cell, Db, Millis, Pool};
use rtdb_value::error::{Anomaly, Result};

use super::{Answer, CANDIDATES, Dialer, Request};

#[path = "served_claims_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod served_claims_step;

use served_claims_step::{Fault, Heard, Reply, Wait, wait_seconds};

/// How long one node may take to answer before the reader asks the next: every candidate is asked well within a claim's
/// lease ([`rtdb_log::served::SERVED_CLAIM_LEASE`]).
const KEEP_WITHIN: Duration = Duration::from_secs(wait_seconds(Wait::Keep));
/// How long a starting reader waits for a node of its pool to open its served log.
const OPEN_WITHIN: Duration = Duration::from_secs(wait_seconds(Wait::Open));
const OPEN_RETRY: Duration = Duration::from_secs(wait_seconds(Wait::Retry));
const _: () = assert!(served_claims_step::fits_lease(CANDIDATES, rtdb_log::served::SERVED_CLAIM_LEASE.as_secs()));

/// Passive Object: the reader's end. It asks the pool's nodes in the order the database ranks them, so one node keeps a
/// database's claims while the membership stands.
pub struct ServedByPool {
    dialer: Dialer,
    records: ControlRecords,
    cell: Cell,
    pool: Pool,
    view: parking_lot::Mutex<Option<Arc<PoolView>>>,
}

impl ServedByPool {
    pub fn new(dialer: Dialer, records: ControlRecords, cell: Cell, pool: Pool) -> Arc<Self> {
        Arc::new(Self { dialer, records, cell, pool, view: parking_lot::Mutex::default() })
    }

    /// Returns once a node of the pool can keep claims for this process, or refuses: a reader no node keeps claims for
    /// does not start.
    pub async fn open(&self) -> Result<()> {
        let within = DispatchBudget::within(self.dialer.monotonic(), OPEN_WITHIN);
        loop {
            let error = match self.ask(self.pool.as_str(), &Request::OpenServedClaims).await {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            if served_claims_step::gives_up(within.retry_after(OPEN_RETRY).await) { return Err(error); }
        }
    }

    async fn nodes(&self, key: &str) -> Result<Vec<WriterPeer>> {
        let now = rtdb_cell_registers::timing::wall_millis(self.dialer.wall());
        let view = match self.held(now) {
            Some(view) => view,
            None => self.read_view().await?,
        };
        Ok(view.writer_peers(&self.cell, &self.pool, key, now, None))
    }

    fn held(&self, now: Millis) -> Option<Arc<PoolView>> {
        let held = self.view.lock().clone();
        let fresh = held.as_ref().is_some_and(|view| view.is_fresh(now));
        served_claims_step::reused(held, fresh)
    }

    async fn read_view(&self) -> Result<Arc<PoolView>> {
        let read = Membership::published(&self.records, &self.pool).await?.map(Arc::new).ok_or_else(no_node)?;
        *self.view.lock() = Some(Arc::clone(&read));
        Ok(read)
    }

    /// The next claim reads the membership again where no node kept this one: these nodes may be gone.
    async fn ask(&self, key: &str, request: &Request) -> Result<()> {
        let nodes = self.nodes(key).await?;
        let answer = self.ask_ranked(nodes, request).await;
        if served_claims_step::forgets(answer.is_ok()) { *self.view.lock() = None; }
        answer
    }

    /// Asks the ranked nodes in turn. A node that refused may lack what the next one has, so each is asked.
    async fn ask_ranked(&self, nodes: Vec<WriterPeer>, request: &Request) -> Result<()> {
        let mut last = no_node();
        let asked = served_claims_step::asked_nodes(nodes.len(), CANDIDATES);
        for node in nodes.into_iter().take(asked) {
            match self.ask_node(&node, request).await {
                Ok(()) => return Ok(()),
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    async fn ask_node(&self, node: &WriterPeer, request: &Request) -> Result<()> {
        let budget = DispatchBudget::within(self.dialer.monotonic(), KEEP_WITHIN);
        let reply = reply_of(self.dialer.request_writer_peer(node, request, &budget).await);
        match served_claims_step::heard(reply) {
            Heard::Kept => Ok(()),
            Heard::Failed(error) => Err(error),
            Heard::Mistaken => Err(another_answer()),
        }
    }
}

fn reply_of(answer: Result<Answer>) -> Reply<Anomaly> {
    match answer {
        Ok(Answer::Done) => Reply::Kept,
        Ok(Answer::Refused(error)) => Reply::Refused(error),
        Ok(_) => Reply::AnotherAnswer,
        Err(error) => Reply::Unreached(error),
    }
}

impl PoolClaims for ServedByPool {
    fn keep(&self, db: uuid::Uuid, segment: SegmentId, position: Lsn) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let db = Db(db);
            let request = Request::KeepServedClaim { db, segment: uuid::Uuid::from_u128(segment.0), position: position.0 };
            self.ask(&db.to_string(), &request).await
        })
    }
}

fn no_node() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::SERVED_CLAIMS, served_claims_step::text(Fault::NoNode))
}

fn another_answer() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::PEER_IDENTITY, served_claims_step::text(Fault::AnotherAnswer))
}
