//! Composition of the production steps.

use crate::{cut_views_step, databases_step, leave_step, probe_step, quarantine_step, restorable_floor_step};
use vstd::prelude::*;

verus! {

proof fn configured_limits_are_stable(request: usize, maximum: usize)
    requires maximum > 0,
    ensures
        cut_views_step::clamped(cut_views_step::clamped(request, maximum), maximum)
            == cut_views_step::clamped(request, maximum),
        cut_views_step::cache_size(cut_views_step::cache_size(request))
            == cut_views_step::cache_size(request),
{
}

proof fn catalog_and_evidence_agree(byte: u8)
    ensures databases_step::key_pair(byte) == (
        quarantine_step::digit(byte as int / 16),
        quarantine_step::digit(byte as int % 16),
    ),
{
}

proof fn a_named_segment_has_only_one_writer(named: Option<u128>, a: Option<u128>, b: Option<u128>)
    requires probe_step::agrees(named, a), probe_step::agrees(named, b),
    ensures a == b, named is Some,
{
}

proof fn clamping_age_preserves_expiry(elapsed: u128, expiry: u64)
    ensures (probe_step::age(elapsed) >= expiry) <==> (elapsed >= expiry as u128),
{
}

proof fn the_origin_has_no_archive_or_settled_prefix(archive: Option<u64>, settled: u64)
    requires restorable_floor_step::consistent(restorable_floor_step::origin().0, archive, settled),
    ensures archive is None, settled == 0,
{
}

proof fn raising_preserves_a_settled_prefix(old_floor: u64, new_floor: u64, archive: Option<u64>, settled: u64)
    requires old_floor <= new_floor, restorable_floor_step::consistent(old_floor, archive, settled),
    ensures restorable_floor_step::consistent(new_floor, archive, settled),
{
}

proof fn checking_a_seal_twice_can_only_remove_evidence(seal: Option<u64>, first: bool, second: bool)
    ensures quarantine_step::held(quarantine_step::held(seal, first), second)
        == quarantine_step::held(seal, first && second),
{
}

proof fn dropping_one_guard_restores_the_count(count: usize)
    requires count < usize::MAX,
    ensures
        leave_step::raised(count) is Some,
        match leave_step::raised(count) {
            Some(next) => next > 0 && leave_step::lowered(next) == Some(count),
            None => false,
        },
{
}

}
