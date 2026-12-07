//! What each kind of write adds to a shard writer's decision (SHARD-v1 §3): an ordinary transaction, or a granted
//! serving write whose workload grant must outlive its decision.

use std::borrow::Cow;

use rtdb_tx::transact::Transact;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};

use super::ShardWriter;

/// A request routed to a shard writer.
pub enum ShardRequest {
    /// An ordinary transaction.
    Plain(Transact),
    /// A serving write under a workload grant, refused once the grant expires before its decision.
    Granted { transact: Transact, expiry: Timestamp },
}

impl ShardRequest {
    /// The transaction the request runs.
    pub fn transact(&self) -> &Transact {
        match self {
            Self::Plain(transact) | Self::Granted { transact, .. } => transact,
        }
    }

    /// Whether the request runs alone in its batch.
    pub(super) fn alone(&self) -> bool { self.adapter() }

    /// Whether the request is an adapter submission: it runs alone, and home appends its frame alone, so its Exact
    /// seal is its own append's, as today's.
    pub(super) fn adapter(&self) -> bool { self.transact().adapter_submit().is_some() }
}

/// A request ready to decide.
pub(super) struct Ready<'a> {
    pub(super) transact: Cow<'a, Transact>,
    pub(super) kind: Kind,
}

pub(super) enum Kind {
    Plain,
    Granted { expiry: Timestamp },
}

impl Kind {
    /// A granted serving write's grant must outlive its decision.
    pub(super) fn check_grant(&self, now: Timestamp) -> Result<()> {
        match self {
            Self::Granted { expiry } if now >= *expiry => Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.auth/workload-grant",
                "The workload grant expired before the writer decision")),
            _ => Ok(()),
        }
    }

    /// Whether the request asks a framed grant `(v, v + 1)`: its original stays pending until its terminal.
    pub(super) fn framed(&self, transact: &Transact) -> bool { transact.takes_terminal() }
}

impl ShardWriter {
    /// `request` ready to decide.
    pub(super) fn ready<'a>(&self, request: &'a ShardRequest) -> Ready<'a> {
        match request {
            ShardRequest::Plain(transact) => Ready { transact: Cow::Borrowed(transact), kind: Kind::Plain },
            ShardRequest::Granted { transact, expiry } => Ready { transact: Cow::Borrowed(transact), kind: Kind::Granted { expiry: *expiry } },
        }
    }
}
