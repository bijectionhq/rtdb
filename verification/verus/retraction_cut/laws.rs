// The retraction cut rule (Lean `RTDB.Read.Changes.seenAt`): what `VersionedRetractions` in
// `format/src/timeseries.rs` relies on for its mask, point check, delta recording, compaction and rewind.
use crate::coord::Version;
use crate::retraction_cut::{Deltas, ascending, hidden, naming, seen_at, stamps};
use crate::retraction_cut::{Names, masked_at, reads_names};
use crate::row_masks::{gathered, joins};
use crate::retraction_frame::{
    Delta, MAX_DELTAS, a_bitmap_has_one_stored_form, a_delta_has_one_stored_form, a_stored_bitmap_reads_back,
    a_stored_delta_reads_back, bitmap_in, delta_in, deltas_in, proper_bitmap, proper_deltas, retractions_in, written_deltas,
    written_retractions,
};
use crate::varint::{bytes, canonical, parse, prepend};
use vstd::prelude::*;

/// Reading one row agrees with looking it up in the whole mask assembled for the same cut.
#[verus_spec(
    with Ghost(names): Ghost<Names<T>>
    requires
        deltas.well(),
        reads_names(contains, names),
        forall|held: T, more: &T| #[trigger] call_requires(join, (held, more)),
        forall|held: T, more: &T, joined: T| #[trigger] call_ensures(join, (held, more), joined)
            ==> names(joined) == (names(held) || names(*more)),
)]
fn point_and_whole_mask_agree<T, J: Fn(T, &T) -> T, F: Fn(&T) -> bool>(
    base: T, deltas: &Deltas<T>, cut: Version, join: J, contains: F,
) {
    let in_base = contains(&base);
    proof! { assert(joins(join, names)); }
    let mask = gathered(base, deltas, cut, join);
    let in_mask = contains(&mask);
    let point = masked_at(in_base, deltas.all(), cut, contains);
    proof! { assert(point == in_mask); }
}

verus! {

fn the_default_deltas_are_empty_at_every_cut(cut: Version) {
    let deltas = Deltas::<u8>::default();
    let visible = deltas.seen(cut);
    assert(visible@.len() == 0);
}

/// A delta committed at or before the cut is seen, and one committed after it is not.
pub fn a_delta_is_seen_iff_committed_by_the_cut(deltas: &[(Version, u8)], cut: Version, i: usize)
    requires ascending(deltas@), i < deltas@.len(),
{
    let seen = seen_at(deltas, cut);
    assert((i < seen) == (deltas@[i as int].0.0 <= cut.0));
}

/// A later cut sees at least as many deltas.
pub fn a_later_cut_sees_more(deltas: &[(Version, u8)], early: Version, late: Version)
    requires ascending(deltas@), early.0 <= late.0,
{
    let before = seen_at(deltas, early);
    let after = seen_at(deltas, late);
    if before > after {
        assert(deltas@[after as int].0.0 <= early.0);
        assert(late.0 < deltas@[after as int].0.0);
    }
    assert(before <= after);
}

/// A delta at the cut is the last one seen: recording a delta at an existing version merges into it.
pub fn a_delta_at_the_cut_is_the_last_seen(deltas: &[(Version, u8)], cut: Version, i: usize)
    requires ascending(deltas@), i < deltas@.len(), deltas@[i as int].0.0 == cut.0,
{
    let seen = seen_at(deltas, cut);
    assert(i < seen);
    if i + 1 < seen {
        assert(deltas@[i as int].0.0 < deltas@[i + 1].0.0);
    }
    assert(i + 1 == seen);
}

/// A delta for a version not yet recorded goes right after the seen prefix: every seen delta is older and every
/// other one newer, so inserting it there keeps the deltas ascending.
pub fn a_new_delta_goes_after_the_seen_prefix(deltas: &[(Version, u8)], cut: Version)
    requires
        ascending(deltas@),
        forall |i: int| 0 <= i < deltas@.len() ==> (#[trigger] deltas@[i]).0.0 != cut.0,
{
    let seen = seen_at(deltas, cut);
    assert(forall |i: int| 0 <= i < seen ==> (#[trigger] deltas@[i]).0.0 < cut.0);
    assert(forall |i: int| seen <= i < deltas@.len() ==> cut.0 < (#[trigger] deltas@[i]).0.0);
}

/// Folding the deltas up to a floor into the base changes no read from the floor on.
pub fn a_compaction_changes_no_read_from_its_floor_on(
    deltas: Deltas<u8>, floor: Version, Ghost(names): Ghost<spec_fn(u8) -> bool>, Ghost(cut): Ghost<u64>,
)
    requires deltas.well(), floor.0 <= cut,
{
    let mut deltas = deltas;
    let ghost before = deltas.list();
    let folded = deltas.take_through(floor);
    proof {
        let after = deltas.list();
        let count = folded@.len() as int;
        let in_base = exists|i: int| 0 <= i < count && names((#[trigger] folded@[i]).1);
        if in_base {
            let i = choose|i: int| 0 <= i < count && names((#[trigger] folded@[i]).1);
            assert(before[i] == folded@[i]);
            assert(stamps(before)[i] <= floor.0);
            assert(naming(before, names)[i]);
            assert(stamps(before)[i] <= cut);
        }
        if hidden(after, names, cut) {
            let i = choose|i: int| 0 <= i && i < stamps(after).len() && naming(after, names)[i]
                && (#[trigger] stamps(after)[i]) <= cut;
            assert(before[i + count] == after[i]);
            assert(naming(before, names)[i + count]);
            assert(stamps(before)[i + count] <= cut);
        }
        if hidden(before, names, cut) {
            let i = choose|i: int| 0 <= i && i < stamps(before).len() && naming(before, names)[i]
                && (#[trigger] stamps(before)[i]) <= cut;
            if i < count {
                assert(folded@[i] == before[i]);
                assert(in_base);
            } else {
                assert(after[i - count] == before[i]);
                assert(naming(after, names)[i - count]);
                assert(stamps(after)[i - count] <= cut);
            }
        }
        assert(hidden(before, names, cut) == (in_base || hidden(after, names, cut)));
    }
}

/// A rewind changes no read up to its cut, and leaves no delta after it.
pub fn a_rewind_keeps_each_read_up_to_its_cut(
    deltas: Deltas<u8>, cut: Version, Ghost(names): Ghost<spec_fn(u8) -> bool>, Ghost(at): Ghost<u64>,
)
    requires deltas.well(), at <= cut.0,
{
    let mut deltas = deltas;
    let ghost before = deltas.list();
    deltas.rewind(cut);
    proof {
        let after = deltas.list();
        assert forall|i: int| 0 <= i < after.len() implies (#[trigger] after[i]).0.0 <= cut.0 by {
            assert(stamps(before)[i] <= cut.0);
        }
        if hidden(after, names, at) {
            let i = choose|i: int| 0 <= i && i < stamps(after).len() && naming(after, names)[i]
                && (#[trigger] stamps(after)[i]) <= at;
            assert(before[i] == after[i]);
            assert(naming(before, names)[i]);
            assert(stamps(before)[i] <= at);
        }
        if hidden(before, names, at) {
            let i = choose|i: int| 0 <= i && i < stamps(before).len() && naming(before, names)[i]
                && (#[trigger] stamps(before)[i]) <= at;
            assert(i < after.len());
            assert(after[i] == before[i]);
            assert(naming(after, names)[i]);
            assert(stamps(after)[i] <= at);
        }
        assert(hidden(before, names, at) == hidden(after, names, at));
    }
}

proof fn stored_deltas_read_back(deltas: Seq<Delta>, after: Option<u64>, tail: Seq<u8>)
    requires proper_deltas(deltas, after),
    ensures deltas_in(written_deltas(deltas, tail), deltas.len(), after) == Some((deltas, tail)),
    decreases deltas.len(),
{
    reveal(proper_deltas);
    reveal(written_deltas);
    reveal(deltas_in);
    if deltas.len() == 0 {
        assert(deltas =~= Seq::empty());
    } else {
        let more = deltas.skip(1);
        stored_deltas_read_back(more, Some(deltas[0].version), tail);
        a_stored_delta_reads_back(deltas[0], written_deltas(more, tail));
        assert(seq![deltas[0]] + more =~= deltas);
    }
}

proof fn deltas_have_one_stored_form(input: Seq<u8>, count: nat, after: Option<u64>)
    ensures deltas_in(input, count, after) matches Some((deltas, tail)) ==>
        deltas.len() == count && proper_deltas(deltas, after) && written_deltas(deltas, tail) == input,
    decreases count,
{
    reveal(proper_deltas);
    reveal(written_deltas);
    reveal(deltas_in);
    if count > 0 && deltas_in(input, count, after) is Some {
        let (deltas, tail) = deltas_in(input, count, after)->0;
        let (first, rest) = delta_in(input)->0;
        let (more, _) = deltas_in(rest, (count - 1) as nat, Some(first.version))->0;
        a_delta_has_one_stored_form(input);
        deltas_have_one_stored_form(rest, (count - 1) as nat, Some(first.version));
        assert(deltas[0] == first);
        assert(deltas.skip(1) =~= more);
    }
}

/// Retractions that are stored are read back.
pub proof fn stored_retractions_read_back(base: Seq<u8>, deltas: Seq<Delta>)
    requires proper_bitmap(base), deltas.len() <= MAX_DELTAS, proper_deltas(deltas, None),
    ensures retractions_in(written_retractions(base, deltas)) == Some((base, deltas)),
{
    let form = written_deltas(deltas, Seq::empty());
    a_stored_bitmap_reads_back(base, bytes(deltas.len() as u64) + form);
    prepend(deltas.len() as u64, form, u64::MAX);
    stored_deltas_read_back(deltas, None, Seq::empty());
}

/// Bytes that are read as retractions are their one stored form.
pub proof fn retractions_have_one_stored_form(input: Seq<u8>)
    ensures retractions_in(input) matches Some((base, deltas)) ==> {
        &&& proper_bitmap(base) && deltas.len() <= MAX_DELTAS && proper_deltas(deltas, None)
        &&& written_retractions(base, deltas) == input
    },
{
    if retractions_in(input) is Some {
        let (_, at_count) = bitmap_in(input)->0;
        a_bitmap_has_one_stored_form(input);
        canonical(at_count, u64::MAX);
        let (count, at_deltas) = parse(at_count, u64::MAX)->Ok_0;
        deltas_have_one_stored_form(at_deltas, count as nat, None);
        let (_, rest) = deltas_in(at_deltas, count as nat, None)->0;
        assert(rest =~= Seq::empty());
    }
}

/// Bytes that are refused are the stored form of no retractions.
pub proof fn a_refused_input_stores_no_retractions(input: Seq<u8>, base: Seq<u8>, deltas: Seq<Delta>)
    requires retractions_in(input) is None, proper_bitmap(base), deltas.len() <= MAX_DELTAS, proper_deltas(deltas, None),
    ensures written_retractions(base, deltas) != input,
{
    stored_retractions_read_back(base, deltas);
}

}
