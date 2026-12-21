//! Durable identity used by the erasure ledger, attachment lists and
//! publication custody index. The clear unit is never part of this key.

#![allow(unexpected_cfgs)]

/// The domain-separated SHA-256 digest of an erasure unit.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
pub struct UnitDigest(pub [u8; 32]);
