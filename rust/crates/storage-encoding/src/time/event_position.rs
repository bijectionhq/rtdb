//! An event's place in its partition's history, and the transaction that wrote it.
//!
//! `verification/verus/event_time` mounts this file.

#![allow(unexpected_cfgs)]

use crate::position::{TransactionKey, TxId};
use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Position within the partition history. The enclosing catalog or replica
/// record authenticates the history and partition to which this belongs.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct EventPosition {
    pub transaction: TxId,
    pub ordinal: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EventPosition {
    /// The transaction and ordinal of a positioned event, as the event order takes them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match position { Some(at) => Some((at.transaction.0, at.ordinal)), None => None },
    ))]
    #[allow(clippy::manual_map)] // The contract needs the explicit match.
    pub(super) fn coordinates(position: Option<Self>) -> Option<(i64, u64)> {
        match position {
            Some(at) => Some((at.transaction.0, at.ordinal)),
            None => None,
        }
    }

    /// Whether the transaction of `key` wrote the event at `position` and `system_from`. Tied transactions share a
    /// system time, so only the position tells one from its twin, and an unpositioned event names no writer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (position matches Some(at) && at.transaction.0 == key.tx_id.0 && system_from.0 == key.system_time.0),
    ))]
    pub(super) fn written_in(position: Option<Self>, system_from: Timestamp, key: TransactionKey) -> bool {
        match position {
            Some(at) => at.transaction.0 == key.tx_id.0 && system_from.0 == key.system_time.0,
            None => false,
        }
    }
}
