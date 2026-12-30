#![allow(unexpected_cfgs)]

use rtdb_value::database::Version;
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TxId(pub i64);

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default transaction identifier.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for TxId {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 0))]
    fn default() -> Self { Self(0) }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TransactionKey { pub tx_id: TxId, pub system_time: Timestamp }

#[cfg(verus_keep_ghost)]
verus! {

/// The batches of one log, oldest first. Each joined it by [`TransactionKey::advances`], so versions rise along it and
/// times do not fall.
pub open spec fn rises(line: Seq<TransactionKey>) -> bool {
    forall|i: int, j: int| 0 <= i < j < line.len() ==>
        (#[trigger] line[i]).tx_id.0 < (#[trigger] line[j]).tx_id.0 && line[i].system_time.0 <= line[j].system_time.0
}

} // verus!

/// The live-index basis is either empty or the complete signed key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left == right)))]
pub fn same_tx_basis(left: Option<TransactionKey>, right: Option<TransactionKey>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(a), Some(b)) => a.tx_id.0 == b.tx_id.0 && a.system_time.0 == b.system_time.0,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
impl TxId {
    /// Transaction ids have a signed representation. The largest positive
    /// id is addressable, and its successor has no transaction id.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if version.0 <= i64::MAX { Some(TxId(version.0 as i64)) } else { None },
    ))]
    pub fn from_version(version: Version) -> Option<TxId> {
        if version.0 > i64::MAX as u64 { return None; }
        Some(TxId(version.0 as i64))
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
impl TransactionKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if version.0 <= i64::MAX {
            Some(TransactionKey { tx_id: TxId(version.0 as i64), system_time })
        } else { None },
    ))]
    pub fn from_version(version: Version, system_time: Timestamp) -> Option<TransactionKey> {
        Some(TransactionKey { tx_id: TxId::from_version(version)?, system_time })
    }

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_keys_round_trip_only_on_the_shared_range() {
        for time in [Timestamp(i64::MIN), Timestamp(0), Timestamp(i64::MAX)] {
            for id in [0, 1, i64::MAX] {
                let key = TransactionKey { tx_id: TxId(id), system_time: time };
                let version = Version(id as u64);
                assert_eq!(TransactionKey::from_version(version, time), Some(key));
                assert_eq!(key.version(), Some(version));
            }
            for version in [Version(i64::MAX as u64 + 1), Version(u64::MAX)] {
                assert_eq!(TransactionKey::from_version(version, time), None);
            }
            for id in [i64::MIN, -1] {
                assert_eq!(TransactionKey { tx_id: TxId(id), system_time: time }.version(), None);
            }
        }
    }
}
