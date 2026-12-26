//! When two buckets are attested as those of a key home, and what a lineage key is bound to.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Two buckets are attested only where nothing drifted and each is the one that the home opened.
pub(crate) open spec fn sound(drifts: usize, primary: bool, replica: bool) -> bool {
    drifts == 0 && primary && replica
}

}

/// Whether the settings that were read are those of the two buckets that the home opened.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (primary && replica)))]
pub(crate) fn own_buckets(primary: bool, replica: bool) -> bool {
    primary && replica
}

/// The drifts to report: those of the pair, and one more where the settings are not those of the home's own buckets.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0 <==> drifts == 0 && own,
    drifts < usize::MAX ==> out == drifts + if own { 0int } else { 1 },
))]
pub(crate) fn drifts_with(drifts: usize, own: bool) -> usize {
    if own || drifts == usize::MAX { drifts } else { drifts + 1 }
}

/// Whether the home may state that both buckets lie in an object store.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> drifts == 0))]
pub(crate) fn is_attested(drifts: usize) -> bool {
    drifts == 0
}

/// What the key of a family is bound to when it is wrapped: the domain of the format and the family.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == domain@ + family@))]
pub(crate) fn bound_to(domain: &[u8], family: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(domain);
    bytes.extend_from_slice(family);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= domain@ + family@); }
    bytes
}
