//! Pure Verus-verified writer pipeline admission, pin-read, follower, floor, authority, and
//! keeper-time selection decisions for `writer/src/pipeline.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Resolution of `WriterCore::require_prefix` over loaded prefix and sticky regression state.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PrefixStatus<P, E> {
    Loaded(P),
    Regressed(E),
    Missing,
}

/// Whether `pin_read` must refuse `INCOMPLETE` because the applied head position lies below `at_pos`.
#[cfg_attr(verus_keep_ghost, verus_spec(incomplete =>
    ensures
        incomplete == (head_pos < at_pos),
))]
pub fn pin_read_incomplete(head_pos: u64, at_pos: u64) -> bool {
    head_pos < at_pos
}

/// Whether an observed restorable floor strictly advances the writer's seen floor position.
#[cfg_attr(verus_keep_ghost, verus_spec(advances =>
    ensures
        advances == (floor_pos > seen_pos),
))]
pub fn restorable_floor_advances(floor_pos: u64, seen_pos: u64) -> bool {
    floor_pos > seen_pos
}

/// Whether a read-only seat may accept an exclusive follower assignment.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (!has_writer && follower_count == 0),
))]
pub fn follower_assign_admitted(has_writer: bool, follower_count: usize) -> bool {
    !has_writer && follower_count == 0
}

/// Whether the caller owns the exclusive follower state on an unseated/non-writer seat.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (same_owner && !has_writer),
))]
pub fn follower_state_admitted(same_owner: bool, has_writer: bool) -> bool {
    same_owner && !has_writer
}

/// Whether an admitted operation's writer epoch still matches the active writer on the seat.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches == (has_writer && current_epoch == expected_epoch),
))]
pub fn writer_authority_matches(has_writer: bool, current_epoch: u64, expected_epoch: u64) -> bool {
    has_writer && current_epoch == expected_epoch
}

/// Only a durable writer at the replay cut can supply the transactions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match writer {
        Some((same_cut, durable)) => out == if same_cut { durable } else { replay },
        None => out == replay,
    },
))]
pub(super) fn durable_transactions_step<T>(replay: T, writer: Option<(bool, T)>) -> T {
    match writer {
        Some((true, durable)) => durable,
        Some((false, _)) | None => replay,
    }
}

/// Withhold the ready prefix until the ledger reader covers every folded erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if unread_erase is Some { None } else { ready },
))]
pub(super) fn mirror_source_step<P>(ready: Option<P>, unread_erase: Option<u64>) -> Option<P> {
    match unread_erase {
        Some(_) => None,
        None => ready,
    }
}

/// A regressed seat can still hold its applied prefix. Report the fault only when the prefix is absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match prefix {
        Some(value) => out == PrefixStatus::Loaded(value),
        None => match fault {
            Some(error) => out == PrefixStatus::Regressed(error),
            None => out is Missing,
        },
    },
))]
pub(super) fn prefix_step<P, E>(prefix: Option<P>, fault: Option<E>) -> PrefixStatus<P, E> {
    match (prefix, fault) {
        (Some(value), _) => PrefixStatus::Loaded(value),
        (None, Some(error)) => PrefixStatus::Regressed(error),
        (None, None) => PrefixStatus::Missing,
    }
}

/// Clamps a duration's microsecond count into `u64` (`u64::MAX` on overflow).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (micros <= u64::MAX as u128) ==> (out as u128 == micros),
        (micros > u64::MAX as u128) ==> (out == u64::MAX),
))]
pub fn saturating_duration_micros(micros: u128) -> u64 {
    if micros <= u64::MAX as u128 {
        micros as u64
    } else {
        u64::MAX
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(!all_taken && !ended),
))]
pub(super) fn interest_ended(all_taken: bool, ended: bool) -> bool {
    all_taken || ended
}

/// Without an explicit lost image the birth root must belong to this database and start an empty line.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (lost || (own && empty_basis)),
))]
pub fn loss_image_owned(lost: bool, own: bool, empty_basis: bool) -> bool {
    lost || (own && empty_basis)
}

/// A predecessor obligation must end strictly before the parked segment begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (end < base)))]
pub fn drop_precedes(end: u64, base: u64) -> bool {
    end < base
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= moment && out >= floor,
    out == moment || out == floor,
))]
pub(super) fn census_bound(moment: i64, floor: i64) -> i64 {
    if moment < floor { floor } else { moment }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= census && out >= upper && out >= lower,
    out == census || out == upper || out == lower,
))]
pub(super) fn grant_floor(census: i64, upper: i64, lower: i64) -> i64 {
    census_bound(census_bound(census, upper), lower)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> target > applied,
))]
pub(super) fn follower_behind(applied: u64, target: u64) -> bool {
    applied < target
}
