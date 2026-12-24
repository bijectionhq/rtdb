//! Durable identity used by the erasure ledger, attachment lists and
//! publication custody index. The clear unit is never part of this key.

#![allow(unexpected_cfgs)]

/// The domain-separated SHA-256 digest of an erasure unit. Digests are ordered as their bytes (`crate::lawful_keys`).
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the bytes alone.")]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct UnitDigest(pub [u8; 32]);
