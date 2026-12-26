//! Pure verified decision steps and state machines for `rtdb-budget::memory`.
//!
//! Covers child limit clamping, parent/overdraft/prepaid link classification,
//! snapshot-budget eligibility, checked backing-slice byte arithmetic, refusal
//! cause resolution, available-byte walking, peak-update gating, reservation
//! absorption prechecks, erase-page budget routing and lasting refusal disclosure.
//!
//! `verification/verus/w11_cchb_steps` mounts this file and `rust/crates/budget` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `levels::Up`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UpKind {
    Root,
    TooDeep,
    Under,
    Shared,
    Beyond,
    Prepaid,
}

/// Why a budget refused a charge.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CauseKind {
    /// The limit has no room now.
    Full,
    /// One erase alone reads more than the limit on its reads.
    EraseTooLong,
    /// The pages of one erase hold more than the limit on large pages.
    PageTooLarge,
    /// Another erase of the node holds the bytes beyond the budget.
    ReserveLent,
    /// The budget stands under too many others, so it admits nothing. A larger limit does not help.
    TooManyLevels,
}

/// Pure tag mirroring `levels::Denied`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DeniedKind {
    Full,
    TooLarge,
    Lent,
}

/// Next walk step when estimating available bytes up a budget chain.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AvailableWalk {
    Stop,
    Parent,
    ParentWithShare,
}

/// Pure precheck verdict for `MemoryReservation::absorb`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AbsorbCheck {
    Admitted,
    DifferentBudget,
    HasBacking,
}

/// Decision for `MemoryBudget::pages_of_erase` once the enclosing overdraft is locked.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PagesAction {
    NotEligible,
    ReuseExisting,
    CreateNew,
}

/// Effective child budget limit: never exceeds the parent's installed limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= parent_limit && out <= requested,
        requested <= parent_limit ==> out == requested,
        requested > parent_limit ==> out == parent_limit,
))]
pub fn child_limit(parent_limit: usize, requested: usize) -> usize {
    if requested <= parent_limit {
        requested
    } else {
        parent_limit
    }
}

/// Whether a budget level link exposes a traversable parent budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> ((kind is Under) || (kind is Shared) || (kind is Beyond)),
))]
pub fn up_has_parent(kind: UpKind) -> bool {
    match kind {
        UpKind::Root | UpKind::TooDeep | UpKind::Prepaid => false,
        UpKind::Under | UpKind::Shared | UpKind::Beyond => true,
    }
}

/// Whether a budget level is itself an overdraft (`Up::Beyond`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kind is Beyond),
))]
pub fn up_is_beyond(kind: UpKind) -> bool {
    match kind {
        UpKind::Beyond => true,
        UpKind::Root | UpKind::TooDeep | UpKind::Under | UpKind::Shared | UpKind::Prepaid => false,
    }
}

/// Whether a budget level is prepaid (`Up::Prepaid`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kind is Prepaid),
))]
pub fn up_is_prepaid(kind: UpKind) -> bool {
    match kind {
        UpKind::Prepaid => true,
        UpKind::Root | UpKind::TooDeep | UpKind::Under | UpKind::Shared | UpKind::Beyond => false,
    }
}

/// Whether one child-to-parent hop may share a snapshot budget (ordinary `Under` with identical limit).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_under && child_limit == parent_limit),
))]
pub fn snapshot_step_valid(is_under: bool, child_limit: usize, parent_limit: usize) -> bool {
    is_under && child_limit == parent_limit
}

/// Whether the root reached by walking `snapshot_budget` is eligible (must not be prepaid).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !is_prepaid,
))]
pub fn snapshot_root_eligible(is_prepaid: bool) -> bool {
    !is_prepaid
}

/// Total reservation bytes including `backing_len` pointer slots of `slot_size` bytes, refusing overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == bytes as int + backing_len as int * slot_size as int,
        out is None ==> bytes as int + backing_len as int * slot_size as int > usize::MAX as int,
))]
pub fn combined_backing_bytes(bytes: usize, backing_len: usize, slot_size: usize) -> Option<usize> {
    let slots = backing_len.checked_mul(slot_size)?;
    bytes.checked_add(slots)
}

/// Maps a budget's own `Up` link and page flag to the cause reported when its limit refuses.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ((kind is Beyond) && for_pages) ==> (out is PageTooLarge),
        ((kind is Beyond) && !for_pages) ==> (out is EraseTooLong),
        (kind is TooDeep) ==> (out is TooManyLevels),
        (!(kind is Beyond) && !(kind is TooDeep)) ==> (out is Full),
))]
pub fn cause_for_level(kind: UpKind, for_pages: bool) -> CauseKind {
    match kind {
        UpKind::Beyond => {
            if for_pages {
                CauseKind::PageTooLarge
            } else {
                CauseKind::EraseTooLong
            }
        }
        UpKind::TooDeep => CauseKind::TooManyLevels,
        UpKind::Root | UpKind::Under | UpKind::Shared | UpKind::Prepaid => CauseKind::Full,
    }
}

/// Resolves the refusal cause for a `levels::Denied` outcome.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (denied is Full) ==> out == level_cause,
        (denied is TooLarge) ==> (out is Full),
        (denied is Lent) ==> (out is ReserveLent),
))]
pub fn cause_for_denied(denied: DeniedKind, level_cause: CauseKind) -> CauseKind {
    match denied {
        DeniedKind::Full => level_cause,
        DeniedKind::TooLarge => CauseKind::Full,
        DeniedKind::Lent => CauseKind::ReserveLent,
    }
}

/// Demand attributable to one owner and the tightest limit seen so far.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Need {
    pub needed: usize,
    pub allowed: usize,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn demand(held: usize, more: usize) -> usize {
    if held + more <= usize::MAX { (held + more) as usize } else { usize::MAX }
}
}

/// Only an ordinary full budget can establish that a read will never fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> cause is Full,
    out matches Some(need) ==> need.needed == demand(held, more) && need.allowed == usize::MAX,
))]
pub fn initial_need(cause: CauseKind, held: usize, more: usize) -> Option<Need> {
    match cause {
        CauseKind::Full => Some(Need { needed: held.saturating_add(more), allowed: usize::MAX }),
        CauseKind::EraseTooLong | CauseKind::PageTooLarge | CauseKind::ReserveLent | CauseKind::TooManyLevels => None,
    }
}

/// Only an exclusive read scope can attribute its whole balance to this owner.
/// A prepayment or overdraft makes the ordinary ceiling inconclusive.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (kind is Prepaid || kind is Beyond),
    out matches Some(next) ==> {
        &&& next.allowed == if limit < prior.allowed { limit } else { prior.allowed }
        &&& next.needed == match read {
            Some(used) => if demand(used, more) > prior.needed { demand(used, more) } else { prior.needed },
            None => prior.needed,
        }
    },
))]
pub fn need_at_level(prior: Need, kind: UpKind, limit: usize, read: Option<usize>, more: usize) -> Option<Need> {
    match kind {
        UpKind::Prepaid | UpKind::Beyond => return None,
        UpKind::Under | UpKind::Root | UpKind::Shared | UpKind::TooDeep => {}
    }
    let mut needed = prior.needed;
    if let Some(used) = read {
        let total = used.saturating_add(more);
        if total > needed { needed = total; }
    }
    Some(Need { needed, allowed: child_limit(prior.allowed, limit) })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> needed > allowed))]
pub fn exceeds_ceiling(needed: u64, allowed: u64) -> bool { needed > allowed }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unpublished && has_sizes))]
pub fn ends_write(unpublished: bool, has_sizes: bool) -> bool { unpublished && has_sizes }

/// A scoped read's lasting refusal carries no byte counts.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadRefusal {
    Unchanged,
    Scoped,
    Detailed(u64, u64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unchanged <==> !memory || sizes is None,
    out is Scoped <==> memory && sizes is Some && !sees_every_row,
    out is Detailed <==> memory && sizes is Some && sees_every_row,
    out matches ReadRefusal::Detailed(needed, allowed) ==> sizes == Some((needed, allowed)),
))]
pub fn read_refusal(memory: bool, sizes: Option<(u64, u64)>, sees_every_row: bool) -> ReadRefusal {
    if !memory { return ReadRefusal::Unchanged; }
    match sizes {
        Some((needed, allowed)) => {
            if sees_every_row { ReadRefusal::Detailed(needed, allowed) } else { ReadRefusal::Scoped }
        }
        None => ReadRefusal::Unchanged,
    }
}

/// Tightens an available-bytes estimate by one level's saturating headroom (`limit - used`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= prior_available,
        limit >= used ==> out <= limit - used,
        limit >= used && prior_available <= limit - used ==> out == prior_available,
        limit >= used && prior_available > limit - used ==> out == limit - used,
        limit < used ==> out == 0usize,
))]
pub fn available_at_level(prior_available: usize, limit: usize, used: usize) -> usize {
    let room = if limit >= used { limit - used } else { 0 };
    if prior_available <= room {
        prior_available
    } else {
        room
    }
}

/// Tightens an available-bytes estimate by a tenant share's available bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= available && out <= share_available,
        available <= share_available ==> out == available,
        available > share_available ==> out == share_available,
))]
pub fn available_with_share(available: usize, share_available: usize) -> usize {
    if available <= share_available {
        available
    } else {
        share_available
    }
}

/// Decides how `available_bytes` continues walking above the current level.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ((kind is Root) || (kind is TooDeep) || (kind is Beyond)) ==> (out is Stop),
        (kind is Under) ==> (out is Parent),
        (kind is Shared) ==> (out is ParentWithShare),
        ((kind is Prepaid) && prepaid_settled) ==> (out is Parent),
        ((kind is Prepaid) && !prepaid_settled) ==> (out is Stop),
))]
pub fn available_walk_next(kind: UpKind, prepaid_settled: bool) -> AvailableWalk {
    match kind {
        UpKind::Root | UpKind::TooDeep | UpKind::Beyond => AvailableWalk::Stop,
        UpKind::Under => AvailableWalk::Parent,
        UpKind::Shared => AvailableWalk::ParentWithShare,
        UpKind::Prepaid => {
            if prepaid_settled {
                AvailableWalk::Parent
            } else {
                AvailableWalk::Stop
            }
        }
    }
}

/// Whether raising retained bytes to `to` must update the recorded peak.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> to > current_peak,
))]
pub fn peak_should_update(to: usize, current_peak: usize) -> bool {
    to > current_peak
}

/// Prechecks whether one reservation can absorb another's charge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !same_budget ==> (out is DifferentBudget),
        (same_budget && !other_backing_empty) ==> (out is HasBacking),
        (same_budget && other_backing_empty) ==> (out is Admitted),
))]
pub fn absorb_precheck(same_budget: bool, other_backing_empty: bool) -> AbsorbCheck {
    if !same_budget {
        AbsorbCheck::DifferentBudget
    } else if !other_backing_empty {
        AbsorbCheck::HasBacking
    } else {
        AbsorbCheck::Admitted
    }
}

/// Decides how `pages_of_erase` proceeds once the overdraft state is locked.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        for_pages ==> (out is NotEligible),
        (!for_pages && has_cached_pages) ==> (out is ReuseExisting),
        (!for_pages && !has_cached_pages) ==> (out is CreateNew),
))]
pub fn pages_of_erase_action(for_pages: bool, has_cached_pages: bool) -> PagesAction {
    if for_pages {
        PagesAction::NotEligible
    } else if has_cached_pages {
        PagesAction::ReuseExisting
    } else {
        PagesAction::CreateNew
    }
}
