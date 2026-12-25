//! What a transaction is declared as. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::ClientKey;

/// Sealed transaction access mode: only the read-write arm carries a [`ClientKey`].
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TxnCharacteristics {
    ReadOnly,
    ReadWrite { key: Option<ClientKey> },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TxnCharacteristics {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is ReadOnly))]
    pub fn read_only() -> Self { Self::ReadOnly }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (TxnCharacteristics::ReadWrite { key })))]
    pub fn read_write(key: Option<ClientKey>) -> Self { Self::ReadWrite { key } }

    /// The retry key it was declared with. Only a read-write transaction has one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        TxnCharacteristics::ReadWrite { key: Some(key) } => out == Some(&key),
        _ => out is None,
    }))]
    pub fn key(&self) -> Option<&ClientKey> {
        match self {
            Self::ReadOnly => None,
            Self::ReadWrite { key } => key.as_ref(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is ReadOnly)))]
    pub fn is_read_only(&self) -> bool { matches!(self, Self::ReadOnly) }
}
