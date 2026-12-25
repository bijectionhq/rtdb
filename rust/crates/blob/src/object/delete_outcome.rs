//! What a tagged deletion did to its key. Verus area `blob_evidence`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Outcome of a single-send conditional tagged delete (`BlobStore::delete_tagged`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum DeleteOutcome {
    /// The object matched `tag` and was removed by this call.
    Deleted,
    /// The object was already absent (`404` / `NotFound`); this call removed nothing and cannot
    /// rule out an intervening `tag -> B -> deleted` transition.
    Missing,
    /// Another version occupies the key (`412`); this call removed nothing.
    Conflict,
}

#[cfg(verus_keep_ghost)]
verus! {

impl DeleteOutcome {
    /// The provider removed the version that the caller named. `held`: the version at the key when the provider answered.
    pub open spec fn tells<V>(self, held: Option<V>, named: V, after: Option<V>) -> bool {
        match self {
            DeleteOutcome::Deleted => held == Some(named) && after is None,
            DeleteOutcome::Missing => held is None && after is None,
            DeleteOutcome::Conflict => held is Some && held != Some(named) && after == held,
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DeleteOutcome {
    /// Whether this call itself matched `tag` and removed the object.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Deleted)))]
    pub fn is_deleted(self) -> bool {
        matches!(self, Self::Deleted)
    }

    /// Whether the key is absent after the call (either deleted by this call or already missing).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(self is Conflict)))]
    pub fn is_absent(self) -> bool {
        matches!(self, Self::Deleted | Self::Missing)
    }
}
