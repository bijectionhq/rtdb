use crate::blocks::shown;
use crate::selection::{adds, first_seen, total, Edit, Selection, Window};
use vstd::prelude::*;

verus! {

/// An entry of one version: what a read asks of it, and whether it asserts.
pub(crate) type Signed = (Edit, bool);

pub(crate) open spec fn sign(asserts: bool, amount: int) -> int { if asserts { amount } else { -amount } }

/// What the entries of one version add up to in a read.
#[verifier::opaque]
pub(crate) open spec fn net(selection: Selection, cut: u64, edits: Seq<Signed>) -> int
    decreases edits.len(),
{
    if edits.len() == 0 {
        0
    } else {
        net(selection, cut, edits.drop_last()) + sign(edits.last().1, adds(selection, cut, edits.last().0))
    }
}

/// An entry speaks of the valid instant `v`, as the rows stand at the cut and at the system time `system`.
pub(crate) open spec fn speaks(edit: Edit, cut: u64, system: int, v: int, now: int) -> bool {
    edit.at <= cut && edit.time <= system && match edit.slice {
        Some(slice) => slice.from <= v < slice.to && now < slice.expiry,
        None => false,
    }
}

/// How often a version is asserted at the valid instant `v`, less how often it is retracted there. A full read of the table
/// shows the version at `v` exactly where this is one.
#[verifier::opaque]
pub(crate) open spec fn stands(edits: Seq<Signed>, cut: u64, system: int, v: int, now: int) -> int
    decreases edits.len(),
{
    if edits.len() == 0 {
        0
    } else {
        stands(edits.drop_last(), cut, system, v, now)
            + sign(edits.last().1, if speaks(edits.last().0, cut, system, v, now) { 1 } else { 0 })
    }
}

/// `stands`, added up over the valid instants `from..to`.
#[verifier::opaque]
pub(crate) open spec fn instants(edits: Seq<Signed>, cut: u64, system: int, from: int, to: int, now: int) -> int
    decreases to - from,
{
    if to <= from { 0 } else { instants(edits, cut, system, from, to - 1, now) + stands(edits, cut, system, to - 1, now) }
}

/// An entry adds one for each instant of the window that it speaks of.
proof fn the_last_entry_adds_its_instants(edits: Seq<Signed>, cut: u64, system: int, from: int, to: int, now: int)
    requires edits.len() > 0,
    ensures
        instants(edits, cut, system, from, to, now) == instants(edits.drop_last(), cut, system, from, to, now)
            + sign(edits.last().1, match edits.last().0.slice {
                Some(slice) => if edits.last().0.at <= cut && edits.last().0.time <= system {
                    shown(slice.from as int, slice.to as int, from, to, now, slice.expiry as int)
                } else { 0 },
                None => 0,
            }),
    decreases to - from,
{
    reveal_with_fuel(instants, 1);
    reveal_with_fuel(stands, 1);
    if from < to { the_last_entry_adds_its_instants(edits, cut, system, from, to - 1, now); }
}

proof fn no_entry_stands_nowhere(edits: Seq<Signed>, cut: u64, system: int, from: int, to: int, now: int)
    requires edits.len() == 0,
    ensures instants(edits, cut, system, from, to, now) == 0,
    decreases to - from,
{
    reveal_with_fuel(instants, 1);
    reveal_with_fuel(stands, 1);
    if from < to { no_entry_stands_nowhere(edits, cut, system, from, to - 1, now); }
}

/// Where no instant is retracted more often than it is asserted, the sum is above zero exactly where one stands.
proof fn a_sum_finds_an_instant(edits: Seq<Signed>, cut: u64, system: int, from: int, to: int, now: int)
    requires forall|v: int| from <= v < to ==> #[trigger] stands(edits, cut, system, v, now) >= 0,
    ensures
        instants(edits, cut, system, from, to, now) >= 0,
        instants(edits, cut, system, from, to, now) > 0
            <==> exists|v: int| from <= v < to && #[trigger] stands(edits, cut, system, v, now) > 0,
    decreases to - from,
{
    reveal_with_fuel(instants, 1);
    if from < to {
        a_sum_finds_an_instant(edits, cut, system, from, to - 1, now);
        assert(stands(edits, cut, system, to - 1, now) >= 0);
    }
}

// LAW SECTION-SELECTION-1. The signed widths of a version add up to the instants of the window at which it stands.
pub(crate) proof fn widths_count_instants(cut: u64, edits: Seq<Signed>, window: Window, now: i64)
    ensures
        net(Selection::Valid { window, now }, cut, edits)
            == instants(edits, cut, i64::MAX as int, window.from as int, window.to as int, now as int),
    decreases edits.len(),
{
    reveal_with_fuel(net, 1);
    let (from, to) = (window.from as int, window.to as int);
    if edits.len() == 0 {
        no_entry_stands_nowhere(edits, cut, i64::MAX as int, from, to, now as int);
    } else {
        widths_count_instants(cut, edits.drop_last(), window, now);
        the_last_entry_adds_its_instants(edits, cut, i64::MAX as int, from, to, now as int);
    }
}

// LAW SECTION-SELECTION-2. A read by valid time answers a version exactly where a full read shows it at some instant of the
// window. An index retracts only what it asserted, so no instant stands below zero (LAW ENTRY-CHANGES-1).
pub(crate) proof fn a_window_answers_what_a_full_read_shows(cut: u64, edits: Seq<Signed>, window: Window, now: i64)
    requires
        forall|v: int| window.from <= v < window.to ==> #[trigger] stands(edits, cut, i64::MAX as int, v, now as int) >= 0,
    ensures
        net(Selection::Valid { window, now }, cut, edits) > 0
            <==> exists|v: int| window.from <= v < window.to && #[trigger] stands(edits, cut, i64::MAX as int, v, now as int) > 0,
{
    widths_count_instants(cut, edits, window, now);
    a_sum_finds_an_instant(edits, cut, i64::MAX as int, window.from as int, window.to as int, now as int);
}

/// The sums of a read by both clocks count the instants as of the first instant that the version is seen.
proof fn widths_count_instants_as_of(cut: u64, edits: Seq<Signed>, born: i64, window: Window, now: i64, system: Window)
    requires forall|i: int| 0 <= i < edits.len() ==> (#[trigger] edits[i]).0.system_from == born,
    ensures
        net(Selection::Bitemporal { window, now, system }, cut, edits) == if first_seen(born as int, system) < system.to {
            instants(edits, cut, first_seen(born as int, system), window.from as int, window.to as int, now as int)
        } else { 0 },
    decreases edits.len(),
{
    reveal_with_fuel(net, 1);
    let first = first_seen(born as int, system);
    let (from, to) = (window.from as int, window.to as int);
    if edits.len() == 0 {
        no_entry_stands_nowhere(edits, cut, first, from, to, now as int);
    } else {
        let rest = edits.drop_last();
        assert forall|i: int| 0 <= i < rest.len() implies (#[trigger] rest[i]).0.system_from == born by {
            assert(rest[i] == edits[i]);
        }
        assert(edits.last() == edits[edits.len() - 1]);
        widths_count_instants_as_of(cut, rest, born, window, now, system);
        the_last_entry_adds_its_instants(edits, cut, first, from, to, now as int);
    }
}

// LAW SECTION-SELECTION-3. A read by both clocks answers a version exactly where a full read shows it at some instant of
// both windows. The valid time of a version only shrinks after it was written (LAW ENTRY-CHANGES-2), so the first instant at
// which it can be seen decides.
pub(crate) proof fn both_windows_answer_what_a_full_read_shows(
    cut: u64, edits: Seq<Signed>, born: i64, window: Window, now: i64, system: Window,
)
    requires
        forall|i: int| 0 <= i < edits.len() ==> (#[trigger] edits[i]).0.system_from == born,
        forall|s: int, v: int| born <= s ==> #[trigger] stands(edits, cut, s, v, now as int) >= 0,
        forall|s: int, t: int, v: int| born <= s <= t ==>
            #[trigger] stands(edits, cut, t, v, now as int) <= #[trigger] stands(edits, cut, s, v, now as int),
    ensures
        net(Selection::Bitemporal { window, now, system }, cut, edits) > 0
            <==> exists|s: int, v: int| born <= s && system.from <= s < system.to && window.from <= v < window.to
                && #[trigger] stands(edits, cut, s, v, now as int) > 0,
{
    let first = first_seen(born as int, system);
    widths_count_instants_as_of(cut, edits, born, window, now, system);
    a_sum_finds_an_instant(edits, cut, first, window.from as int, window.to as int, now as int);
    if exists|s: int, v: int| born <= s && system.from <= s < system.to && window.from <= v < window.to
        && #[trigger] stands(edits, cut, s, v, now as int) > 0 {
        let (s, v) = choose|s: int, v: int| born <= s && system.from <= s < system.to && window.from <= v < window.to
            && #[trigger] stands(edits, cut, s, v, now as int) > 0;
        assert(first <= s);
        assert(stands(edits, cut, s, v, now as int) <= stands(edits, cut, first, v, now as int));
    }
}

/// The parts that `Net` takes for these entries.
pub(crate) open spec fn parts(selection: Selection, cut: u64, edits: Seq<Signed>) -> Seq<(int, bool, int)> {
    Seq::new(edits.len(), |i: int| (adds(selection, cut, edits[i].0), edits[i].1, i))
}

// LAW SECTION-SELECTION-4. What `Net` holds after the entries of a version is their sum in the read.
pub(crate) proof fn the_parts_add_up_to_the_net(selection: Selection, cut: u64, edits: Seq<Signed>)
    ensures total(parts(selection, cut, edits)) == net(selection, cut, edits),
    decreases edits.len(),
{
    reveal(total);
    reveal_with_fuel(net, 1);
    if edits.len() > 0 {
        let rest = edits.drop_last();
        the_parts_add_up_to_the_net(selection, cut, rest);
        assert(parts(selection, cut, edits).drop_last() =~= parts(selection, cut, rest));
        assert(parts(selection, cut, edits).last() == parts(selection, cut, edits)[edits.len() - 1]);
        assert(edits.last() == edits[edits.len() - 1]);
    }
}

}
