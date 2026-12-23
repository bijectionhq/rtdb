use crate::publish_step::{
    EraseStanding, erase_standing, accepts_erase_position, attaches_tail, can_close_below, covers_cut, erase_position_matches,
    erase_position_matches_split,
};
use vstd::prelude::*;

verus! {

/// With an aligned map (`version = lsn + d`) the version form at the mapped versions is the split-stream form.
pub proof fn the_split_form_agrees_with_the_version_form_on_an_aligned_map(
    catalog_folded: nat, applying: nat, erase_lsn: nat, offset: nat,
)
    ensures
        erase_position_matches(catalog_folded + offset, applying + offset, erase_lsn + offset)
            == erase_position_matches_split(catalog_folded, applying, erase_lsn),
{
}

/// With `d = 0` the two forms are one, so the existing version proof is the instance.
pub proof fn the_forms_coincide_at_offset_zero(catalog: nat, applying: nat, erase: nat)
    ensures erase_position_matches(catalog, applying, erase) == erase_position_matches_split(catalog, applying, erase),
{
    the_split_form_agrees_with_the_version_form_on_an_aligned_map(catalog, applying, erase, 0);
}

/// Under `d > 0`, the erase's catalog event folded at its own record is accepted, and one record later is refused.
pub fn an_erase_folds_only_at_its_own_record(catalog: u64, erase: u64)
    requires catalog <= erase, erase < u64::MAX,
{
    let own = accepts_erase_position(catalog, erase, erase);
    assert(own);
    let later = accepts_erase_position(catalog, erase + 1, erase);
    assert(!later);
}

/// Comparing an applying log position with the erase's version under `d > 0` refuses the erase's own record.
pub proof fn mixing_a_log_position_with_a_version_refuses_the_own_record(catalog_folded: nat, erase_lsn: nat, offset: nat)
    requires catalog_folded <= erase_lsn, 0 < offset,
    ensures
        erase_position_matches_split(catalog_folded, erase_lsn, erase_lsn),
        !erase_position_matches_split(catalog_folded, erase_lsn, erase_lsn + offset),
{
}

pub fn a_tail_cannot_skip_unflushed_rows(flushed: u64, lower: u64, upper: u64, at: u64)
    requires flushed < lower,
{
    let accepted = attaches_tail(flushed, lower, upper, at);
    assert(!accepted);
}

pub fn a_recorded_rewrite_can_cover_only_earlier_erases(base: u64, erase: u64, at: u64, covered: u64)
    requires base < erase < at, covered < erase,
{
    let standing = erase_standing(base, erase, at, Some(covered), &[]);
    assert(standing is FollowsPlan);
}

/// LAW: a publication that stands masked every erase of its table in each input that it read. `erase` is the latest, and
/// `earlier` is any of them.
pub fn a_standing_publication_masked_every_erase(
    base: u64, erase: u64, at: u64, witness: Option<u64>, admitted: &[u64], earlier: u64,
)
    requires earlier <= erase,
{
    let standing = erase_standing(base, erase, at, witness, admitted);
    if let EraseStanding::Masked = standing {
        assert(earlier < at);
        assert(earlier <= base || (witness is Some && earlier <= witness->Some_0));
        assert forall|i: int| 0 <= i < admitted@.len() implies
            earlier <= #[trigger] admitted@[i] || (witness is Some && earlier <= witness->Some_0) by {
            assert(crate::publish_step::erase_covers_input(admitted@[i] as nat, erase as nat, crate::publish_step::named(witness)));
        }
    }
}

pub fn a_floor_needs_a_full_flushed_prefix(bound: u64, floor: u64, flushed: u64)
    requires flushed < bound,
{
    let accepted = can_close_below(bound, floor, flushed);
    assert(!accepted);
}

pub fn the_removal_cut_does_not_retain_the_input(open: u64, removed: u64) {
    let reachable = covers_cut(open, Some(removed), removed);
    assert(!reachable);
}

}
