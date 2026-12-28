//! Proof, reservation and pool evidence for a relayed order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bound(named: Option<bool>) -> bool {
    named != Some(false)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < 32 ==> #[trigger] shown@[i] == assigned@[i],
))]
pub(crate) fn same_member(shown: &[u8; 32], assigned: &[u8; 32]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32,
            forall|i: int| 0 <= i < at ==> #[trigger] shown@[i] == assigned@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        if shown[at] != assigned[at] { return false; }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actor || authority),
))]
pub(crate) fn revoked(actor: bool, authority: bool) -> bool {
    actor || authority
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bound(named),
))]
pub(crate) fn name_bound(named: Option<bool>) -> bool {
    match named { Some(matches) => matches, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (member == Some(true)),
))]
pub(crate) fn in_audience(member: Option<bool>) -> bool {
    match member { Some(admits) => admits, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (planned == Some(child)),
))]
pub(crate) fn planned_child(planned: Option<u128>, child: u128) -> bool {
    match planned { Some(id) => id == child, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (disposition == Some(Some(true))),
))]
pub(crate) fn claimed_child(disposition: Option<Option<bool>>) -> bool {
    match disposition {
        Some(Some(owns)) => owns,
        Some(None) | None => false,
    }
}

/// Missing and unrelated reservations disclose the same refusal at a given pool watermark.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> issued <= watermark))]
pub(super) fn reservation_expired(issued: i64, watermark: i64) -> bool {
    watermark >= issued
}
