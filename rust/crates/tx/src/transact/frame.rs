//! Value types carried between the writer's speculative head and `rtdb-tx` deciders.

use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_fold_persisted::persisted::ReadKey;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

use super::{Effect, Receipt};

/// What the speculative head asks the writer driver to do with one request.
#[derive(Debug)]
pub enum Decision {
    /// Reply now: a replayed receipt for an acknowledged key, or a validation answered at the
    /// durable head. Nothing is appended.
    Answer(Receipt),
    /// Non-terminal `not_before` refusal (`witnessed_lo < not_before`): writes nothing and
    /// receipts nothing; the caller retries under the same key after `retry_after`.
    NotYet { retry_after: std::time::Duration },
    /// Append `record` at `position`, in position order. Reply with the receipt that
    /// acknowledgement releases once `position` is durable.
    Append { position: u64, record: Bytes },
    /// Prefetch these keys at the decision head and decide again.
    NeedReads(BTreeSet<ReadKey>),
}

/// The system time assigned to a decision: `time::assign` against the predecessor and witnessed
/// interval, or the refusal it answered.
pub type GrantedTime = std::result::Result<Timestamp, crate::system_time::TimeRefusal>;

/// The versions one decision takes: its record's, and for a timed write its terminal record's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    pub position: Version,
    pub terminal: Option<Version>,
    pub time: Option<GrantedTime>,
    /// The batch's recorded keeper-witnessed commit time for census moments.
    pub commit_ts: Option<Timestamp>,
}

impl Frame {
    /// The frame of a decision that publishes at its own version.
    pub fn at(position: Version) -> Self {
        Self { position, terminal: None, time: None, commit_ts: None }
    }

    /// The frame of a timed write at `position`, whose terminal record takes the next version.
    pub fn timed(position: Version) -> Result<Self> {
        Ok(Self {
            position,
            terminal: Some(Version(position.0.checked_add(1).ok_or_else(exhausted)?)),
            time: None,
            commit_ts: None,
        })
    }

    /// This frame with the time its grant assigned.
    pub fn granted(self, time: GrantedTime) -> Self {
        Self { time: Some(time), ..self }
    }

    /// This frame with the keeper-witnessed commit time recorded for its batch.
    pub fn with_commit_ts(self, commit_ts: Timestamp) -> Self {
        Self { commit_ts: Some(commit_ts), ..self }
    }
}

/// A transaction's identity: its receipt namespace (scoped transacts) and idempotency key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TxKey {
    pub namespace: Option<[u8; 32]>,
    pub key: Vec<u8>,
}

/// The terminal record of a timed write.
pub struct Terminal {
    /// Append `record` at `position`; it fills the reserved slot and unblocks later appends.
    pub position: u64,
    pub record: Bytes,
    /// On `Refuse`: later decisions that assumed the write would settle. They were never
    /// appended; decide their requests again. Empty on `Settle`.
    pub redecide: Vec<TxKey>,
    /// The timed write's effects, which publish on `Settle` though its record doesn't name them.
    /// Empty on `Refuse`.
    pub settled: Vec<Effect>,
}

pub(crate) fn order_error(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/transaction-order", message)
}

pub(crate) fn exhausted() -> Anomaly {
    order_error("The log position space is exhausted")
}
