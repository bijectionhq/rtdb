#![allow(unexpected_cfgs)]

use crate::coord::Version;
use crate::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
pub struct TxId(pub i64);

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
pub struct TransactionKey { pub tx_id: TxId, pub system_time: Timestamp }

impl TransactionKey {
    /// A signed position before the log has no database version.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.tx_id.0 < 0 { None } else { Some(Version(self.tx_id.0 as u64)) },
    ))]
    pub fn version(self) -> Option<Version> {
        if self.tx_id.0 < 0 { return None; }
        Some(Version(self.tx_id.0 as u64))
    }

    /// A later log position may share its predecessor's system time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match predecessor {
            None => true,
            Some(p) => p.tx_id.0 < self.tx_id.0 && p.system_time.0 <= self.system_time.0,
        },
    ))]
    pub fn advances(self, predecessor: Option<Self>) -> bool {
        match predecessor {
            None => true,
            Some(previous) => previous.tx_id.0 < self.tx_id.0 && previous.system_time.0 <= self.system_time.0,
        }
    }

    /// Compare keys already authenticated in the same history and partition.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self == through ||
            (self.tx_id.0 < through.tx_id.0 && self.system_time.0 <= through.system_time.0)),
    ))]
    pub fn at_or_before(self, through: Self) -> bool {
        (self.tx_id.0 == through.tx_id.0 && self.system_time.0 == through.system_time.0)
            || through.advances(Some(self))
    }
}
