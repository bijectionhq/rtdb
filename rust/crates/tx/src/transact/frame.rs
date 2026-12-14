//! Value types carried between the writer's speculative head and `rtdb-tx` deciders.

use std::collections::BTreeSet;

use rtdb_fold_persisted::persisted::ReadKey;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

use super::Receipt;

/// What the speculative head asks the writer driver to do with one request.
#[derive(Debug)]
pub enum Decision {
    /// Reply now: a replayed receipt for an acknowledged key, or a validation answered at the
    /// durable head. Nothing is appended.
    Answer(Receipt),
    /// Non-terminal `not_before` refusal (`witnessed_lo < not_before`): writes nothing and
    /// receipts nothing; the caller retries under the same key after `retry_after`.
    NotYet { retry_after: std::time::Duration },
    /// Append `entry`, a transaction's metadata sections and batch, at `position`, in position order. Reply with the
    /// receipt that acknowledgement releases once `position` is durable.
    Append { position: u64, entry: rtdb_history::Entry },
    /// Prefetch these keys at the decision head and decide again.
    NeedReads(BTreeSet<ReadKey>),
}

/// The inputs the sequencer used to assign a decision time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GrantedTime {
    pub predecessor: Option<Timestamp>,
    pub request: crate::system_time::TimeReq,
    pub lead: Option<u64>,
}

impl GrantedTime {
    pub fn assigned(self) -> std::result::Result<Timestamp, crate::system_time::TimeRefusal> {
        crate::system_time::assign(self.lead, self.predecessor.map(|time| time.0), self.request).map(Timestamp)
    }
}

/// The version and time one decision takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    pub position: Version,
    pub time: Option<GrantedTime>,
    /// The lower time bound witnessed by the keepers for this decision.
    pub witnessed_lower: Option<Timestamp>,
    /// The keeper-witnessed instant used to weight this batch's census deltas.
    pub census_moment: Option<Timestamp>,
}

impl Frame {
    /// The frame of a decision that publishes at its own version.
    pub fn at(position: Version) -> Self {
        Self { position, time: None, census_moment: None, witnessed_lower: None }
    }

    /// This frame with the time its grant assigned.
    pub fn granted(self, time: GrantedTime) -> Self {
        Self { time: Some(time), ..self }
    }

    /// Records the census moment for this batch.
    pub fn with_census_moment(self, census_moment: Timestamp) -> Self {
        Self { census_moment: Some(census_moment), ..self }
    }

    pub fn with_witnessed_lower(self, witnessed_lower: Timestamp) -> Self {
        Self { witnessed_lower: Some(witnessed_lower), ..self }
    }
}

/// A transaction's identity: its receipt namespace (scoped transacts) and idempotency key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TxKey {
    pub namespace: Option<[u8; 32]>,
    pub key: Vec<u8>,
}

pub(crate) fn order_error(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message)
}
