//! Whose log recorded an erase that a history reflects. Verus area `read_selection`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whose log recorded an erase that this history reflects.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EraseLine {
    /// This history's: its batch at that position names the labels that the erase took from readers.
    Own,
    /// Another's: the record that reflects it here names no label of it, and a fork keeps the labels of a batch it shares
    /// only for the rows that it still holds.
    Inherited,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EraseLine {
    /// The line of an erase that `issuer` recorded, in the history of `reader`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Own) == (issuer == reader)))]
    pub(super) fn of_issuer(issuer: [u8; 16], reader: [u8; 16]) -> Self {
        if issuer == reader {
            #[cfg(verus_keep_ghost)]
            proof! { assert(issuer =~= reader); }
            Self::Own
        } else {
            Self::Inherited
        }
    }

    /// The line of a record at `at`, where the history is that of its parent through `forked_at`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Own) == (forked_at matches Some(through) ==> through < at)))]
    pub(super) fn of_position(at: u64, forked_at: Option<u64>) -> Self {
        match forked_at {
            Some(through) if at <= through => Self::Inherited,
            _ => Self::Own,
        }
    }
}
