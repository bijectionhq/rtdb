//! Which events of the change order lie on one page, receipt by receipt.
//!
//! A page starts at a cursor of the writer's receipts and ends at another one, where the next page starts. A page that starts
//! at a receipt owes that receipt again, for the interests that have not had it. So two pages that follow each other leave no
//! event out, and share at most the one that the cursor between them names. Verus area `page_chain`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use super::page_start::PageStart;
use rtdb_typed::changes::{WriterChangeCursor, owed};
use rtdb_value::{coord::Version, lex_native::compare};
#[cfg(verus_keep_ghost)]
use rtdb_value::lex::{before, leads, order, trails};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: feed_delivery = RTDB.Read.FeedPage.splitsGeneration
pub(crate) open spec fn splits_generation(after: u64, inside: bool, at: u64, generation: u64, end: u64) -> bool {
    generation == at && after < at && (inside || after + 1 < at) && at <= end
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.schemaTouch
pub(crate) open spec fn schema_touch_spec(agreement: Option<bool>) -> bool {
    agreement != Some(true)
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.sameDeclaration
pub(crate) open spec fn same_declaration_spec(
    prior: Option<(u64, bool)>, current: Option<(u64, bool)>, same_visibility: bool,
) -> bool {
    prior == current && (prior is None || same_visibility)
}

/// A page that starts at `start` owes the event. A start at a receipt owes that receipt again.
pub(crate) open spec fn is_due(start: WriterChangeCursor, at: Version, receipt: Seq<u8>) -> bool {
    at.0 > start.stands_in().0
        || (at.0 == start.stands_in().0 && (start.taken() matches Some(taken) && !before(receipt, taken@)))
}

/// The event lies after a cursor whose own receipt is settled.
pub(crate) open spec fn is_after(cursor: WriterChangeCursor, at: Version, receipt: Seq<u8>) -> bool {
    at.0 > cursor.stands_in().0
        || (at.0 == cursor.stands_in().0 && (cursor.taken() matches Some(taken) && before(taken@, receipt)))
}

/// The scan from a cursor names the event. It takes the receipt of the cursor again where the flag says so.
pub(crate) open spec fn is_scanned(from: (WriterChangeCursor, bool), at: Version, receipt: Seq<u8>) -> bool {
    if from.1 { is_due(from.0, at, receipt) } else { is_after(from.0, at, receipt) }
}

/// A page that ends at `end` holds the event, if it owes it.
pub(crate) open spec fn is_reached(end: WriterChangeCursor, at: Version, receipt: Seq<u8>) -> bool {
    at.0 < end.stands_in().0
        || (at.0 == end.stands_in().0 && (end.taken() matches Some(last) ==> !before(last@, receipt)))
}

/// The place of the last event of a page that may hold `most` new ones.
pub(crate) open spec fn last_place(most: usize) -> int { if most == 0 { 1 } else { most as int } }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_due(start, at, receipt@)))]
pub(super) fn due(start: WriterChangeCursor, at: Version, receipt: &[u8; 32]) -> bool {
    let past = match start.receipt() {
        Some(taken) => Some(!matches!(compare(receipt.as_slice(), taken.as_slice()), Ordering::Less)),
        None => None,
    };
    owed(at.0, start.version().0, past)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_reached(end, at, receipt@)))]
pub(super) fn reached(end: WriterChangeCursor, at: Version, receipt: &[u8; 32]) -> bool {
    let version = end.version();
    if at.0 != version.0 { return at.0 < version.0; }
    match end.receipt() {
        Some(last) => !matches!(compare(last.as_slice(), receipt.as_slice()), Ordering::Less),
        None => true,
    }
}

/// The end of a page: its `last` receipt where the page leaves others out, or any receipt of the commit at `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    last is None ==> out.stands_in().0 == through && out.taken() is None,
    last matches Some(last) ==> out.stands_in() == last.0 && out.taken() == Some(last.1),
))]
pub(super) fn end_of(through: u64, last: Option<(Version, [u8; 32])>) -> WriterChangeCursor {
    match last {
        Some((at, receipt)) => WriterChangeCursor::event(at, receipt),
        None => WriterChangeCursor::commit(Version(through)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> one.stands_in().0 > other.stands_in().0
        || (one.stands_in().0 == other.stands_in().0 && (other.taken() matches Some(than)
            && (one.taken() matches Some(taken) ==> before(than@, taken@)))),
))]
fn stands_later(one: WriterChangeCursor, other: WriterChangeCursor) -> bool {
    let (version, than) = (one.version(), other.version());
    if version.0 != than.0 { return version.0 > than.0; }
    match (one.receipt(), other.receipt()) {
        (Some(taken), Some(than)) => matches!(compare(taken.as_slice(), than.as_slice()), Ordering::Greater),
        (None, Some(_)) => true,
        (_, None) => false,
    }
}

/// Where the scan of a lane starts. The lane has settled what it took at `lane`, and the page as a whole starts at `page`.
/// The flag says that the scan takes the receipt of its start again. The scan names exactly the events that both leave open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 ==> out.0.taken() is Some,
    forall|at: Version, receipt: Seq<u8>| #[trigger] is_scanned(out, at, receipt)
        <==> is_due(page, at, receipt) && is_after(lane, at, receipt),
))]
pub(super) fn scan_start(page: WriterChangeCursor, lane: WriterChangeCursor) -> (WriterChangeCursor, bool) {
    let start = if stands_later(page, lane) { (page, page.receipt().is_some()) } else { (lane, false) };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: Version, receipt: Seq<u8>| #[trigger] is_scanned(start, at, receipt)
            <==> is_due(page, at, receipt) && is_after(lane, at, receipt) by {
            if page.taken() is Some && lane.taken() is Some {
                let (taken, than) = (page.taken()->0@, lane.taken()->0@);
                if before(than, taken) {
                    if !before(receipt, taken) { leads(than, taken, receipt); }
                } else if before(than, receipt) {
                    trails(taken, than, receipt);
                    order(taken, receipt);
                }
            }
        }
    }
    start
}

/// The last event of a page that may hold `most` new ones, where the page leaves others out. `events` are what follows the
/// start of the page, in order. The first of them can be the receipt that the page starts at, so one more is held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        events.obeys_prophetic_iter_laws(),
        events.decrease() is Some,
    ensures
        out is None <==> events.remaining().len() <= last_place(most) + 1,
        out matches Some(last) ==> last == events.remaining()[last_place(most)],
))]
pub(super) fn last_of_page<I: Iterator>(events: I, most: usize) -> Option<I::Item> {
    let mut rest = events;
    let mut left = if most == 0 { 1 } else { most };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = IteratorSpec::remaining(&rest);
        let ghost mut seen: int = 0;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all == events.remaining(),
            0 <= seen <= all.len(),
            seen + left == last_place(most),
            IteratorSpec::remaining(&rest) == all.skip(seen),
            IteratorSpec::obeys_prophetic_iter_laws(&rest),
            IteratorSpec::decrease(&rest) is Some,
        decreases IteratorSpec::decrease(&rest)->Some_0,
    ))]
    loop {
        let Some(event) = rest.next() else { return None };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(event == all[seen]);
            assert(all.skip(seen).drop_first() =~= all.skip(seen + 1));
        }
        if left == 0 {
            return match rest.next() {
                Some(_) => Some(event),
                None => None,
            };
        }
        left -= 1;
        #[cfg(verus_keep_ghost)]
        proof! { seen = seen + 1; }
    }
}

/// A definition following a drop retains its stamp. Only the drop itself can shorten the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= end,
    out < end <==> splits_generation(start.after, start.inside, at, generation, end),
    out < end ==> out + 1 == at,
))]
pub(super) fn generation_end(start: PageStart, at: u64, generation: u64, end: u64) -> u64 {
    if generation == at { start.holds_until(at, end) } else { end }
}

/// A schema event must be owed at the page start and reached by its end.
/// The returned cursor lets the caller check the lane against that very receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (is_due(start, at, receipt@) && is_reached(end, at, receipt@)),
    out matches Some(cursor) ==> cursor.stands_in() == at && cursor.taken() == Some(receipt),
))]
pub(super) fn schema_receipt(
    start: WriterChangeCursor, end: WriterChangeCursor, at: Version, receipt: [u8; 32],
) -> Option<WriterChangeCursor> {
    if due(start, at, &receipt) && reached(end, at, &receipt) {
        Some(WriterChangeCursor::event(at, receipt))
    } else {
        None
    }
}

/// A declaration includes its generation and drop stamp even if its presentation did not change.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == same_declaration_spec(prior, current, same_visibility),
))]
pub(super) fn same_declaration(
    prior: Option<(u64, bool)>, current: Option<(u64, bool)>, same_visibility: bool,
) -> bool {
    match (prior, current) {
        (None, None) => true,
        (Some((old, dropped)), Some((new, gone))) => old == new && dropped == gone && same_visibility,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

/// Agreement is absent when the two definitions do not show the same rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == schema_touch_spec(agreement)))]
pub(super) fn schema_touch(agreement: Option<bool>) -> bool {
    match agreement {
        Some(same_declaration) => !same_declaration,
        None => true,
    }
}

/// A name absent from the registry is still known during a recorded drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (dropped == Some(true))))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.knownWithoutDefinition
pub(super) fn known_without_definition(dropped: Option<bool>) -> bool {
    matches!(dropped, Some(true))
}

/// The first entry in newest-first order at or before the cut, including a drop.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the history index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(i) => i < history@.len() && history@[i as int].0 <= version
            && forall|j: int| 0 <= j < i ==> (#[trigger] history@[j]).0 > version,
        None => forall|j: int| 0 <= j < history@.len() ==> (#[trigger] history@[j]).0 > version,
    },
))]
pub(super) fn definition_index<T>(history: &[(u64, T)], version: u64) -> Option<usize> {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= history@.len(),
            forall|j: int| 0 <= j < i ==> (#[trigger] history@[j]).0 > version,
        decreases history@.len() - i,
    ))]
    while i < history.len() {
        if history[i].0 <= version { return Some(i); }
        i += 1;
    }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_schema_receipt_can_be_shared_at_the_boundary_but_never_crosses_it() {
        let version = Version(7);
        let boundary = WriterChangeCursor::event(version, [2; 32]);
        assert_eq!(schema_receipt(boundary, boundary, version, [1; 32]), None);
        assert_eq!(schema_receipt(boundary, boundary, version, [2; 32]), Some(boundary));
        assert_eq!(schema_receipt(boundary, boundary, version, [3; 32]), None);
        assert_eq!(schema_receipt(WriterChangeCursor::commit(version), boundary, version, [2; 32]), None);
    }

    #[test]
    fn a_recreated_or_relabelled_table_tells_the_reader_even_with_the_same_rows() {
        let original = Some((7, false));
        for (next, same_visibility) in [(Some((8, false)), true), (Some((7, true)), true), (original, false), (None, true)] {
            assert!(schema_touch(Some(same_declaration(original, next, same_visibility))));
        }
        assert!(!schema_touch(Some(same_declaration(original, original, true))));
        assert!(!schema_touch(Some(same_declaration(None, None, true))));
    }

    #[test]
    fn a_recreated_table_keeps_the_drop_stamp_without_cutting_the_page_again() {
        let event = PageStart { after: 7, inside: true };
        let commit = PageStart { after: 7, inside: false };
        assert_eq!(generation_end(event, 8, 8, 20), 7);
        assert_eq!(generation_end(commit, 8, 8, 20), 20);
        assert_eq!(generation_end(commit, 10, 8, 20), 20);
        assert_eq!(generation_end(commit, 12, 12, 20), 11);
        assert_eq!(generation_end(commit, 0, 0, 20), 20);
        assert_eq!(generation_end(PageStart { after: u64::MAX, inside: false }, u64::MAX, u64::MAX, u64::MAX), u64::MAX);
        assert!(schema_touch(None));
        assert!(schema_touch(Some(false)));
        assert!(!schema_touch(Some(true)));
        assert!(known_without_definition(Some(true)));
        assert!(!known_without_definition(Some(false)));
        assert!(!known_without_definition(None));
    }

    #[test]
    fn definition_lookup_stops_at_a_drop_until_recreation() {
        let history = [(9, Some("new")), (6, None), (2, Some("old"))];
        assert_eq!(definition_index(&history, 1), None);
        assert_eq!(definition_index(&history, 2), Some(2));
        assert_eq!(definition_index(&history, 6), Some(1));
        assert_eq!(definition_index(&history, 8), Some(1));
        assert_eq!(definition_index(&history, 9), Some(0));
        assert_eq!(definition_index(&history, u64::MAX), Some(0));
    }

    /// Unrun.
    #[test]
    fn two_pages_share_only_the_receipt_between_them() {
        let cursors = |version| [
            WriterChangeCursor::commit(Version(version)), WriterChangeCursor::event(Version(version), [1; 32]),
            WriterChangeCursor::event(Version(version), [2; 32]),
        ];
        for middle in (0..3).flat_map(cursors) {
            for (at, receipt) in (0..3).flat_map(|at| [0, 1, 2, 3].map(|byte| (Version(at), [byte; 32]))) {
                let (first, second) = (reached(middle, at, &receipt), due(middle, at, &receipt));
                assert!(first || second);
                assert_eq!(first && second, middle.version() == at && middle.receipt() == Some(receipt));
            }
            for lane in (0..3).flat_map(cursors) {
                assert_eq!(stands_later(middle, lane), middle > lane);
            }
        }
    }

    /// Unrun.
    #[test]
    fn a_page_names_its_last_event_only_where_another_follows() {
        assert_eq!(last_of_page(0..3, 1), Some(1));
        assert_eq!(last_of_page(0..2, 1), None);
        assert_eq!(last_of_page(0..3, 0), Some(1));
        assert_eq!(last_of_page(0..9, 7), Some(7));
        assert_eq!(last_of_page(0..8, 7), None);
    }
}
