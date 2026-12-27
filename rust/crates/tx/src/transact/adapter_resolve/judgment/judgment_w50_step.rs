#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn answers_noop_spec(changed: bool, fence_only: bool, no_claims: bool, publication: bool) -> bool {
    !(changed || !fence_only || !no_claims || publication)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == answers_noop_spec(changed, fence_only, no_claims, publication),
))]
pub(super) fn answers_noop(changed: bool, fence_only: bool, no_claims: bool, publication: bool) -> bool {
    !changed && fence_only && no_claims && !publication
}
