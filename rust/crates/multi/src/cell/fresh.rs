//! Fresh reads at any node (IDEAL draft 4 §4.1, SPEC r4 §4): no lease, no read fence, no signed time.
//!
//! A node that is not the writer answers a fresh read by asking the keepers: `Log::query(segment)` gives the segment's
//! highest accepted position (`target`) and its commit. Once the node's own state covers `target` and `commit ≥
//! target`, the read answers there. A fenced segment means the head moved: re-read the head, never trust a cached
//! `Cold`. A non-fresh read answers at the node's local position and reports it (§9 Q5). Read-your-writes passes the
//! position a write returned as a token: wait until local ≥ token, or go fresh.

use std::sync::Arc;
use std::time::Duration;

use rtdb_journal_logkeeper::log::{Head, Log, Lsn};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use rtdb_directory::Db;
use super::lifecycle::{checked, log_error};
use super::seam::Fut;
use super::db_id;

/// A node's local state of one database: how far it has applied, and a wait for more.
pub trait Local: Send + Sync {
    /// The highest position applied locally.
    fn applied(&self) -> Lsn;
    /// Resolves once `applied() ≥ at`, or with `false` after `within`.
    fn reach(&self, at: Lsn, within: Duration) -> Fut<'_, bool>;
}

/// The position a read answered at, and whether it is fresh. A non-fresh answer carries its cut (§9 Q5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Answered {
    pub at: Lsn,
    pub fresh: bool,
}

/// What a read asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Freshness {
    /// Whatever is local; the answer reports its cut.
    Local,
    /// At least the position a previous write returned (read-your-writes), else fresh.
    AtLeast(Lsn),
    /// Everything committed before the read began.
    Fresh,
}

/// Decides the position a read at a non-writer answers at.
pub async fn position(log: &Arc<dyn Log>, db: Db, local: &dyn Local, freshness: Freshness, within: Duration) -> Result<Answered> {
    match freshness {
        Freshness::Local => return Ok(Answered { at: local.applied(), fresh: false }),
        Freshness::AtLeast(token) => {
            if local.applied() >= token || local.reach(token, within).await? {
                return Ok(Answered { at: local.applied(), fresh: false });
            }
        }
        Freshness::Fresh => {}
    }
    fresh(log, db, local, within).await
}

/// The fresh-read loop: query the head's segment, wait for local and commit to cover the target, re-read the head
/// when the segment is fenced.
pub async fn fresh(log: &Arc<dyn Log>, db: Db, local: &dyn Local, within: Duration) -> Result<Answered> {
    for _ in 0..4 {
        let head = log.head(db_id(db)).await.map_err(log_error)?;
        // A `Cold`'s `through` decides what a fresh read must cover: check the certificate that admits it first.
        checked(log.as_ref(), &head.head)?;
        let segment = match head.head {
            Head::Hot { genesis, .. } => rtdb_journal_logkeeper::log::SegmentRef::new(genesis),
            // Parked: the head's root is everything committed. Local state must cover it.
            Head::Cold { through, .. } => {
                if local.applied() >= through || local.reach(through, within).await? {
                    return Ok(Answered { at: local.applied(), fresh: true });
                }
                return Err(behind(db));
            }
            Head::End { .. } => return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/ended", format!("{db} has ended"))),
        };
        let query = log.query(&segment).await.map_err(log_error)?;
        if query.fenced { continue; }
        if query.answers_at(local.applied()) {
            return Ok(Answered { at: local.applied(), fresh: true });
        }
        if query.commit < query.target {
            // An accepted record is not committed yet: query again once local covers it, which needs its commit.
            local.reach(query.target, within).await?;
            continue;
        }
        if local.reach(query.target, within).await? && query.answers_at(local.applied()) {
            return Ok(Answered { at: local.applied(), fresh: true });
        }
        return Err(behind(db));
    }
    Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/head-moving", format!("{db}'s head kept moving during a fresh read")))
}

fn behind(db: Db) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/read-behind", format!("{db}: this node is behind the committed log; retry at the writer"))
}
