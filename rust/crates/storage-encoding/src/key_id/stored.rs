//! Durable identity used by the erasure ledger, attachment lists and
//! publication index. The clear unit is never part of this key.

#![allow(unexpected_cfgs)]

/// The opaque identity that an erase closes and that a compartment keyring is derived from
/// (`rtdb_keys::compartment`): the domain-separated SHA-256 digest of the unit that the caller chose. Digests are ordered as their bytes (`crate::lawful_keys`).
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the bytes alone.")]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct KeyId(pub [u8; 32]);
