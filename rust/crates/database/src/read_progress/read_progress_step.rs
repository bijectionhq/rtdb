//! Pure verified decision steps and state machines for `rtdb-database::read_progress`.
//!
//! Covers replica progress change detection, read-cut advancement gating, cut-wait
//! retry admission, watched-place observation, control-progress presence, router-place
//! observation, applied-touch wakeup gating, gap floor selection, page-loss classification,
//! erase-outran retry gating, and ancestor retirement boundary checks.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/database` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `ReadCutProgress` variants.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CutProgressKind {
    Replica,
    Attachment,
    Fixed,
}

/// Pure tag mirroring the error categories inspected by `page_loss`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageLossKindTag {
    EraseRetired,
    RetiredOrWitness,
    Restored,
    RankedStale,
    Other,
}

/// Pure tag mirroring `rtdb_typed::read::PageLoss`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageLossTag {
    Erased,
    Retired,
    Restored,
    Differs,
}

/// Whether a replica head's `(position, ended)` differs from the previously seen pair.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pos_a != pos_b || ended_a != ended_b),
))]
pub fn replica_progress_changed(
    pos_a: u64,
    ended_a: bool,
    pos_b: u64,
    ended_b: bool,
) -> bool {
    pos_a != pos_b || ended_a != ended_b
}

/// Whether a replica in `ReadCutProgress::Replica` can still advance (neither ended nor faulted).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!ended && !has_fault),
))]
pub fn replica_can_advance(ended: bool, has_fault: bool) -> bool {
    !ended && !has_fault
}

/// Whether a `ReadCutProgress` source can advance past an unapplied cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (kind is Replica) ==> (out <==> (!replica_ended && !replica_has_fault)),
        (kind is Attachment) ==> out,
        (kind is Fixed) ==> !out,
))]
pub fn cut_progress_can_advance(
    kind: CutProgressKind,
    replica_ended: bool,
    replica_has_fault: bool,
) -> bool {
    match kind {
        CutProgressKind::Replica => !replica_ended && !replica_has_fault,
        CutProgressKind::Attachment => true,
        CutProgressKind::Fixed => false,
    }
}

/// Whether `ReadCutProgress::admit` should wait for progress before retrying a cut attempt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_basis_ahead && can_advance && before_deadline),
))]
pub fn cut_admit_should_wait(
    is_basis_ahead: bool,
    can_advance: bool,
    before_deadline: bool,
) -> bool {
    is_basis_ahead && can_advance && before_deadline
}

/// Whether `WatchedPlaces::observes` wakes on a touch given `wakes()` result and translated-name match.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (wake_is_yes || !has_place || named_matches),
))]
pub fn observes_watched_place(
    wake_is_yes: bool,
    has_place: bool,
    named_matches: bool,
) -> bool {
    if wake_is_yes || !has_place {
        true
    } else {
        named_matches
    }
}

/// Whether `FeedWatch` currently has any registered control-progress watchers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count != 0usize,
))]
pub fn control_has_progress(count: usize) -> bool {
    count != 0
}

/// Whether `AppliedFeedWatch` observes a router touch on `(table, place)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (watches_router_table && observes_place),
))]
pub fn router_place_observed(watches_router_table: bool, observes_place: bool) -> bool {
    watches_router_table && observes_place
}

/// Whether an applied touch `(table, place)` wakes a feed watcher.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (observes_place || (!has_place && watches_witness_table)),
))]
pub fn applied_touch_wakes(
    observes_place: bool,
    has_place: bool,
    watches_witness_table: bool,
) -> bool {
    observes_place || (!has_place && watches_witness_table)
}

/// Computes the combined read floor as the maximum of metadata floor and series retained floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= meta_floor && out >= series_floor,
        out == meta_floor || out == series_floor,
))]
pub fn gaps_floor_version(meta_floor: u64, series_floor: u64) -> u64 {
    if meta_floor >= series_floor {
        meta_floor
    } else {
        series_floor
    }
}

/// Classifies an error into `Option<PageLossTag>`, giving `erased_since_basis` priority.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        erased_since ==> (out matches Some(PageLossTag::Erased)),
        (!erased_since && tag is EraseRetired) ==> (out matches Some(PageLossTag::Erased)),
        (!erased_since && tag is RetiredOrWitness) ==> (out matches Some(PageLossTag::Retired)),
        (!erased_since && tag is Restored) ==> (out matches Some(PageLossTag::Restored)),
        (!erased_since && tag is RankedStale) ==> (out matches Some(PageLossTag::Differs)),
        (!erased_since && tag is Other) ==> (out is None),
))]
pub fn page_loss_from_tag(erased_since: bool, tag: PageLossKindTag) -> Option<PageLossTag> {
    if erased_since {
        return Some(PageLossTag::Erased);
    }
    match tag {
        PageLossKindTag::EraseRetired => Some(PageLossTag::Erased),
        PageLossKindTag::RetiredOrWitness => Some(PageLossTag::Retired),
        PageLossKindTag::Restored => Some(PageLossTag::Restored),
        PageLossKindTag::RankedStale => Some(PageLossTag::Differs),
        PageLossKindTag::Other => None,
    }
}

/// Whether `read_past_erase` should discard the first report and retry once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_err && is_erased_since),
))]
pub fn read_past_erase_retries(is_err: bool, is_erased_since: bool) -> bool {
    is_err && is_erased_since
}

/// Whether an ancestor's retired frontier strictly exceeds the basis's read-through entry (`retired > read_through`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (retired is None) ==> !out,
        (retired matches Some(_) && read_through is None) ==> out,
        (retired matches Some(r) && read_through matches Some(t)) ==> (out <==> r > t),
))]
pub fn ancestor_retired_past_read(retired: Option<u64>, read_through: Option<u64>) -> bool {
    match (retired, read_through) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(r), Some(t)) => r > t,
    }
}
