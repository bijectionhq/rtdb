//! Who keeps the served claims of a process that writes nothing (residual R-04a of premise X-4, premise X-23).
//!
//! A read follower and an analytical reader serve positions of unended tails and may write no log, so they ask a node of
//! their pool to keep each claim in its own served log ([`rtdb_log::served`]). The request is authenticated by the
//! reader's own certificate. The node decides from its registers and the head it reads itself
//! ([`rtdb_log::PoolLog::keep_for_reader`]).

use std::sync::Arc;
use std::time::Duration;

use logkeeper_contract::{BoxFuture, Lsn, SegmentId};
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::{Membership, PoolView, WriterPeer}};
use rtdb_cell_records::records::ControlRecords;
use rtdb_log::served::PoolClaims;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};

use super::{Answer, CANDIDATES, Dialer, Request};

/// How long one node may take to answer before the reader asks the next: every candidate is asked well within a claim's
/// lease ([`rtdb_log::served::SERVED_CLAIM_LEASE`]).
const KEEP_WITHIN: Duration = Duration::from_secs(3);
/// How long a starting reader waits for a node of its pool to open its served log.
const OPEN_WITHIN: Duration = Duration::from_secs(60);
const OPEN_RETRY: Duration = Duration::from_secs(1);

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
            if !within.retry_after(OPEN_RETRY).await { return Err(error); }
        }
    }

    async fn nodes(&self, key: &str) -> Result<Vec<WriterPeer>> {
        let now = rtdb_cell_records::timing::wall_millis(self.dialer.wall());
        let held = self.view.lock().clone().filter(|view| view.is_fresh(now));
        let view = match held {
            Some(view) => view,
            None => {
                let read = Membership::published(&self.records, &self.pool).await?.map(Arc::new).ok_or_else(no_node)?;
                *self.view.lock() = Some(Arc::clone(&read));
                read
            }
        };
        Ok(view.writer_peers(&self.cell, &self.pool, key, now, None))
    }

    /// Asks the ranked nodes in turn. A node that refused may lack what the next one has, so each is asked.
    async fn ask(&self, key: &str, request: &Request) -> Result<()> {
        let mut last = no_node();
        for node in self.nodes(key).await?.into_iter().take(CANDIDATES) {
            let budget = DispatchBudget::within(self.dialer.monotonic(), KEEP_WITHIN);
            last = match self.dialer.request_writer_peer(&node, request, &budget).await {
                Ok(Answer::Done) => return Ok(()),
                Ok(Answer::Refused(error)) => error,
                Ok(_) => Anomaly::from_code(rtdb_cell_records::errors::PEER_IDENTITY, "The node answered another request"),
                Err(error) => error,
            };
        }
        // The next claim reads the membership again: these nodes may be gone.
        *self.view.lock() = None;
        Err(last)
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
    Anomaly::from_code(rtdb_cell_records::errors::SERVED_CLAIMS, "No node of the pool keeps this reader's served claims")
}
