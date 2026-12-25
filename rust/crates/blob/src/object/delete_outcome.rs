//! What a tagged deletion did to its key. Verus area `blob_evidence`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Outcome of a single-send conditional tagged delete (`BlobStore::delete_tagged`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum DeleteOutcome {
    /// The object matched `tag` and was removed by this call.
    Deleted,
    /// The object was already absent (`404` / `NotFound`); this call removed nothing and cannot
    /// rule out an intervening `tag -> B -> deleted` transition.
    Missing,
    /// The version named by `tag` was not at the key (`412`); this call removed nothing. It doesn't prove that something stands
    /// there. S3 answers `412` to `If-Match: *` where the latest version is a delete marker, and its documentation leaves open
    /// what an entity tag gets there. A caller that needs to know what stands reads the key.
    Conflict,
}

#[cfg(verus_keep_ghost)]
verus! {

impl DeleteOutcome {
    /// What the provider did. `held`: the version at the key when it answered, `after`: the one that stood there next.
    pub open spec fn tells<V>(self, held: Option<V>, named: V, after: Option<V>) -> bool {
        match self {
            DeleteOutcome::Deleted => held == Some(named) && after is None,
            DeleteOutcome::Missing => held is None && after is None,
            DeleteOutcome::Conflict => held != Some(named) && after == held,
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

    /// Whether the call proves that the key is absent (deleted by this call or already missing). `false` proves nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(self is Conflict)))]
    pub fn is_absent(self) -> bool {
        matches!(self, Self::Deleted | Self::Missing)
    }
}
