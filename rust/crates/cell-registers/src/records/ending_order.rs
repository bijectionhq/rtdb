//! The order that ended a parked database, as its standing keeps it.
//!
//! The standing states the end and this states who asked for it and what they were told. Both are written by one compare, and
//! the end is derived from the order, so the two never disagree.
use rtdb_domain::end_order::EndOrder;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use super::{DropBasis, DropRecord, TerminalSealEvidenceRecord};
use crate::standing::TerminalDecision;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropOrder {
    /// The name that bound the database. `None` for one that no name served.
    pub name: Option<String>,
    pub record: DropRecord,
    /// The digest of the quarantine evidence that the order named.
    #[serde(with = "crate::byte_text")]
    pub quarantine: Option<[u8; 32]>,
    /// The last masking record of the log, or its end where nobody could read which one is the last. An erase up to here is
    /// published before the data goes.
    pub last_masking: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum EndingOrder {
    Drop(DropOrder),
    /// Another database carries the data on.
    Successor(TerminalSealEvidenceRecord),
}

impl EndingOrder {
    /// The end that this order makes of a log that is parked at `through`.
    pub(super) fn decision(&self, through: u64) -> TerminalDecision {
        match self {
            Self::Drop(_) => TerminalDecision::Dropped { end_position: through },
            Self::Successor(evidence) => TerminalDecision::Sealed {
                successor: evidence.successor, capture_digest: evidence.capture_digest, end_position: through,
                evidence_digest: evidence.digest(),
            },
        }
    }

    /// The name of the order that a statement of the end shows. `None` where nobody ordered a drop.
    pub fn shown(&self) -> Result<Option<EndOrder>> {
        match self {
            Self::Drop(DropOrder { record: DropRecord { basis: DropBasis::Ordered { .. }, .. }, .. }) => {
                let recorded = serde_json::to_vec(self)
                    .map_err(|error| Anomaly::from_code(rtdb_store::errors::CODEC, error.to_string()))?;
                Ok(Some(EndOrder::recorded(&recorded)))
            }
            Self::Drop(_) | Self::Successor(_) => Ok(None),
        }
    }
}
