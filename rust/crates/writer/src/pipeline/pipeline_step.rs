//! Pure Verus-verified writer pipeline admission, pin-read, follower, floor, authority, and
//! keeper-time selection decisions for `writer/src/pipeline.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Resolution of `WriterCore::keeper_time_source` in strict priority order.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeeperTimeSourceKind {
    Writer,
    SeatUninstalled,
    SeatInstalled,
    Fresh,
    None,
}

/// Resolution of `WriterCore::require_prefix` over loaded prefix and sticky regression state.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PrefixStatus {
    Ready,
    Regressed,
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

/// Whether `durable_transactions` may return the speculative writer's durable state.
#[cfg_attr(verus_keep_ghost, verus_spec(uses_writer =>
    ensures
        uses_writer == (has_writer && same_cut),
))]
pub fn durable_uses_writer(has_writer: bool, same_cut: bool) -> bool {
    has_writer && same_cut
}

/// Selects the `KeeperTime` source in strict priority: writer, seated log, fresh probe, or none.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        has_writer ==> (kind is Writer),
        (!has_writer && has_seat && !has_installed_head) ==> (kind is SeatUninstalled),
        (!has_writer && has_seat && has_installed_head) ==> (kind is SeatInstalled),
        (!has_writer && !has_seat && has_fresh) ==> (kind is Fresh),
        (!has_writer && !has_seat && !has_fresh) ==> (kind is None),
))]
pub fn keeper_time_source_kind(
    has_writer: bool,
    has_seat: bool,
    has_installed_head: bool,
    has_fresh: bool,
) -> KeeperTimeSourceKind {
    if has_writer {
        KeeperTimeSourceKind::Writer
    } else if has_seat {
        if !has_installed_head {
            KeeperTimeSourceKind::SeatUninstalled
        } else {
            KeeperTimeSourceKind::SeatInstalled
        }
    } else if has_fresh {
        KeeperTimeSourceKind::Fresh
    } else {
        KeeperTimeSourceKind::None
    }
}

/// Whether `publish_exact_mirror` may expose a new exact state (ready seat with no unread erase).
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (is_ready && !has_unread_erase),
))]
pub fn exact_mirror_eligible(is_ready: bool, has_unread_erase: bool) -> bool {
    is_ready && !has_unread_erase
}

/// Whether a newly opened replica follower must catch up to `target_head`.
#[cfg_attr(verus_keep_ghost, verus_spec(needs =>
    ensures
        needs == (has_seat && target_head > follower_pos),
))]
pub fn follower_needs_catch_up(has_seat: bool, target_head: u64, follower_pos: u64) -> bool {
    has_seat && target_head > follower_pos
}

/// Classifies `require_prefix` into `Ready`, `Regressed`, or `Missing`.
#[cfg_attr(verus_keep_ghost, verus_spec(status =>
    ensures
        has_prefix ==> (status is Ready),
        (!has_prefix && has_regressed) ==> (status is Regressed),
        (!has_prefix && !has_regressed) ==> (status is Missing),
))]
pub fn prefix_status(has_prefix: bool, has_regressed: bool) -> PrefixStatus {
    if has_prefix {
        PrefixStatus::Ready
    } else if has_regressed {
        PrefixStatus::Regressed
    } else {
        PrefixStatus::Missing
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
    out == (lost || (own && empty_basis && empty_predecessor)),
))]
pub fn loss_image_owned(lost: bool, own: bool, empty_basis: bool, empty_predecessor: bool) -> bool {
    lost || (own && empty_basis && empty_predecessor)
}

/// A predecessor obligation must end strictly before the parked segment begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (end < base)))]
pub fn drop_precedes(end: u64, base: u64) -> bool {
    end < base
}
