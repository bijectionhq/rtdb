use vstd::prelude::*;
use vstd::std_specs::iter::IteratorSpec;

use crate::page;
use crate::range::{self, LowerBound, UpperBound};
use crate::read_reply::{self, Header, PageBasisMatch};

verus! {

pub(crate) struct VisibleEntry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub written: u64,
}

pub(crate) struct EventPage {
    pub header: Header,
    pub entries: Vec<VisibleEntry>,
    pub resume: Option<Vec<u8>>,
}

pub(crate) open spec fn produced_complete_prefix(
    out: EventPage, visible: Seq<Result<VisibleEntry, ()>>, limit: nat,
) -> bool {
    &&& out.entries@.len() <= limit
    &&& out.entries@.len() <= visible.len()
    &&& forall|i: int| 0 <= i < out.entries@.len() ==> #[trigger] visible[i] == Ok(out.entries@[i])
    &&& if visible.len() > limit {
        out.entries@.len() == limit
        && out.entries@.len() > 0
        && out.resume is Some
        && out.resume.unwrap()@ == out.entries@[out.entries@.len() as int - 1].key@
    } else {
        out.entries@.len() == visible.len() && out.resume.is_none()
    }
}

/// The native ascending offset is exclusive after the genuine last key.
/// The original range's upper boundary is preserved.
pub(crate) fn resume_after_original_key<K>(start: K, end: Option<K>, last: K, ge_start: bool, lt_end: bool)
    -> (out: (LowerBound<K>, UpperBound<K>))
    requires ge_start && lt_end,
    ensures
        out.0 == LowerBound::Excluded(last),
        out.1 == match end { Some(key) => UpperBound::Excluded(key), None => UpperBound::Unbounded },
{
    let inside = range::key_in_range(ge_start, lt_end);
    range::continuation_bounds(start, end, Some(last), inside, false)
}

/// Compose the shipped collector and Flight header owner for one valid
/// full-value page at the supplied exact Store cut. The iterator is the
/// complete live in-range projection of the native BranchView, supplied
/// by the snapshot and index layer.
pub(crate) fn exact_held_event_page(
    visible: impl Iterator<Item = Result<VisibleEntry, ()>>,
    limit: usize, requested_incarnation: [u8; 16], requested_at: u64,
    observed_incarnation: [u8; 16], observed_at: u64, raw_clock: i64,
) -> (out: Option<EventPage>)
    requires
        visible.obeys_prophetic_iter_laws(), visible.decrease() is Some,
        0 < limit,
        forall|i: int| 0 <= i < visible.remaining().len() ==> (#[trigger] visible.remaining()[i]).is_ok(),
    ensures
        out.is_some() <==> (
            requested_incarnation@ == observed_incarnation@ && requested_at == observed_at
        ),
        out matches Some(reply) ==> (
            reply.header.incarnation@ == requested_incarnation@
            && reply.header.at == requested_at
            && reply.header.clock_micros == Some(raw_clock)
            && produced_complete_prefix(reply, visible.remaining(), limit as nat)
        ),
{
    if !matches!(
        read_reply::match_page_basis(requested_incarnation, requested_at, observed_incarnation, observed_at),
        PageBasisMatch::Exact
    ) {
        return None;
    }
    let collected = page::collect_page(visible, limit);
    let (entries, more) = match collected {
        Ok(page) => page,
        Err(_) => {
            assert(false);
            return None;
        },
    };
    let resume = if more {
        Some(entries[entries.len() - 1].key.clone())
    } else {
        None
    };
    let header = read_reply::header(observed_incarnation, observed_at, raw_clock);
    Some(EventPage { header, entries, resume })
}

/// The checked native page result over a complete visible input and its
/// checked terminal remainder retain the exact full input in order.
pub(crate) proof fn two_native_pages_keep_the_complete_visible_order(
    visible: Seq<Result<VisibleEntry, ()>>, first: EventPage, second: EventPage,
    first_limit: nat, second_limit: nat,
)
    requires
        visible.len() > first_limit,
        produced_complete_prefix(first, visible, first_limit),
        visible.len() - first.entries@.len() <= second_limit,
        produced_complete_prefix(second, visible.skip(first.entries@.len() as int), second_limit),
    ensures
        first.resume.is_some(),
        second.resume.is_none(),
        visible.len() == first.entries@.len() + second.entries@.len(),
        forall|i: int| 0 <= i < visible.len() ==>
            #[trigger] visible[i] == Ok((first.entries@ + second.entries@)[i]),
{
    assert forall|i: int| 0 <= i < visible.len() implies #[trigger] visible[i] == Ok((first.entries@ + second.entries@)[i]) by {
        if i >= first.entries@.len() {
            let at = i - first.entries@.len() as int;
            assert(visible.skip(first.entries@.len() as int)[at] == visible[i]);
        }
    }
}

/// Distinguish the physical last key and writing version from earlier
/// genuine entries and from the held cut that serves the page.
pub(crate) proof fn genuine_lookahead_keeps_the_last_key_and_original_rows(
    visible: Seq<Result<VisibleEntry, ()>>, page: EventPage, limit: nat, held_at: u64,
)
    requires
        produced_complete_prefix(page, visible, limit),
        2 <= limit < visible.len(),
        page.entries@[0].key@ != page.entries@[limit as int - 1].key@,
        page.header.at == held_at,
        page.entries@[limit as int - 1].written < held_at,
    ensures
        page.resume.unwrap()@ == page.entries@[limit as int - 1].key@,
        visible[limit as int - 1] == Ok(page.entries@[limit as int - 1]),
{
    let key = page.entries@[limit as int - 1].key@;
    assert(page.resume.unwrap()@ == key);
    let written = page.entries@[limit as int - 1].written;
    assert(written < held_at);
}

} // verus!
