//! Composition of the production decisions at their acceptance boundaries.

use crate::{claim_step, edits_step, held_copies_step, image_step, late_erase_step, layout_step};
use vstd::prelude::*;

verus! {

proof fn a_removal_never_installs_a_copy(part: u64, named: u64, stored: bool, puts: bool)
    requires held_copies_step::removal(part, named, held_copies_step::removable(stored, puts)),
    ensures part == named, stored, !puts,
{
}

proof fn one_record_has_only_one_count_and_deadline(
    puts: u64, left: u64, right: u64, erases: bool, first: bool, second: bool,
)
    requires
        held_copies_step::copies_match_spec(puts, left),
        held_copies_step::copies_match_spec(puts, right),
        held_copies_step::receipt(true, first, erases, false),
        held_copies_step::receipt(true, second, erases, false),
    ensures left == right, first == second,
{
}

proof fn the_directory_distinguishes_partitions(a: u32, b: u32, count: u32)
    requires
        layout_step::valid_partition(a, count),
        layout_step::valid_partition(b, count),
        layout_step::directory(a, count) == layout_step::directory(b, count),
    ensures a == b,
{
}

proof fn a_foreign_publication_is_never_kept(owner: u128, db: u128, at: u64, next: u64, ge: bool)
    requires owner != db,
    ensures late_erase_step::owned(owner, db, if late_erase_step::newer(at, next, ge) { next } else { at }) is None,
{
}

proof fn publication_selection_never_goes_back(at: u64, next: u64, ge: bool)
    ensures
        (if late_erase_step::newer(at, next, ge) { next } else { at }) >= at,
        (if late_erase_step::newer(at, next, ge) { next } else { at }) >= next,
{
}

proof fn persisted_clock_round_trips(first: i64, second: i64)
    ensures
        edits_step::read_clock::<()>(
            Ok(edits_step::clock(first, second).0), Ok(edits_step::clock(first, second).1),
        ) == Ok((first, second)),
{
}

proof fn the_first_missing_time_wins(first: u32, second: u32)
    ensures edits_step::read_clock(Err(first), Err(second)) == Err(first),
{
}

proof fn a_linked_child_was_born_in_retained_history(floor: u64, head: u64, cut: u64, born: u64, inherited: bool)
    requires image_step::covers(floor, head, cut), image_step::linked(cut, born, inherited),
    ensures image_step::birth(Some(cut)) == born, floor <= born <= head, inherited,
{
}

/// A reopened child accepted from its stored history and attached to its source
/// cannot acquire a lease at another position, even when both cuts are retained.
fn history_and_lease_agree(
    parent: u64, cut: u64, floor: u64, head: u64, born: u64, inherited: bool, path: bool, attached: bool,
) {
    let history = image_step::member_history(Some(parent), born, path, attached);
    let held = image_step::cut_retained(floor, head, cut);
    let matches_birth = image_step::birth_matches(cut, born, inherited);
    if history && held && matches_birth {
        assert(parent == cut && attached && path && inherited);
        assert(floor <= born && born <= head);
    }
}

proof fn tags_and_body_exhaust_the_image(total: usize, tags: usize, body: usize)
    requires image_step::body_size(total, tags) == Some(body),
    ensures body + tags == total,
{
}

proof fn a_full_claim_can_only_extend_a_known_table(candidate: Option<(u64, bool)>, count: usize, entry: u64)
    requires count >= 32, claim_step::admitted(candidate, count) == Some(entry),
    ensures candidate == Some((entry, true)),
{
}

proof fn an_invalid_region_cannot_survive_as_detail(whole: bool, detail: u64)
    ensures claim_step::selected(detail, !claim_step::broad(whole, true)) is None,
{
}

}
