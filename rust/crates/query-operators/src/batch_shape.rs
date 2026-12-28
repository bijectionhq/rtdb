//! Batch date interpretation and page expansion bounds. The Verus area is `batch_shape`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A projection can establish its primary order, but never the source row identity.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ProjectionOrder { Unproven, Primary }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Primary <==> survives,
))]
pub(crate) fn projection_order(survives: bool) -> ProjectionOrder {
    if survives { ProjectionOrder::Primary } else { ProjectionOrder::Unproven }
}

/// Check the evidence before polling the input for a bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if order is Primary { Some(input) } else { None },
))]
pub(crate) fn bound_source<T>(order: ProjectionOrder, input: T) -> Option<T> {
    match order {
        ProjectionOrder::Primary => Some(input),
        ProjectionOrder::Unproven => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (key, None::<I>, direction),
))]
pub(crate) fn primary_only<K, I, D>(key: K, _iid: Option<I>, direction: D) -> (K, Option<I>, D) {
    (key, None, direction)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RecordCharge<S> {
    Borrowed(Option<S>),
    Owned(usize),
}

/// A borrowed array keeps its fragment scratch, while an owned one funds the complete array.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match charge {
        RecordCharge::Borrowed(scratch) => Some((field, scratch)),
        RecordCharge::Owned(array) => if array + field <= usize::MAX {
            Some(((array + field) as usize, None))
        } else { None },
    },
))]
pub(crate) fn record_charge<S>(field: usize, charge: RecordCharge<S>) -> Option<(usize, Option<S>)> {
    match charge {
        RecordCharge::Borrowed(scratch) => Some((field, scratch)),
        RecordCharge::Owned(array) => match array.checked_add(field) {
            Some(bytes) => Some((bytes, None)),
            None => None,
        },
    }
}

/// A physical record exposes values only from a known, inhabited and stable logical layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> description == Some((false, true)),
))]
pub(crate) fn record_layout(description: Option<(bool, bool)>) -> bool {
    match description {
        Some((bottom, stable)) => !bottom && stable,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> schema + 8192 > usize::MAX,
    out matches Some(bytes) ==> bytes == schema + 8192,
))]
pub(crate) fn record_header(schema: usize) -> Option<usize> {
    schema.checked_add(8192)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn borrowed_and_owned_records_retain_different_storage() {
    assert_eq!(record_charge(7, RecordCharge::Borrowed(Some(11))), Some((7, Some(11))));
    assert_eq!(record_charge::<u8>(7, RecordCharge::Borrowed(None)), Some((7, None)));
    assert_eq!(record_charge::<u8>(7, RecordCharge::Owned(11)), Some((18, None)));
    assert_eq!(record_charge::<u8>(1, RecordCharge::Owned(usize::MAX)), None);
    assert_eq!(record_header(usize::MAX - 8192), Some(usize::MAX));
    assert_eq!(record_header(usize::MAX - 8191), None);
    assert!(!record_layout(None));
    assert!(!record_layout(Some((true, true))));
    assert!(!record_layout(Some((false, false))));
    assert!(record_layout(Some((false, true))));
}

/// How SQL operators read dates from a stream of batches.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(PartialEq, Eq, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BatchShape {
    Native,
    Projected,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BatchShape {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Projected)))]
    pub fn admits_dates(self) -> bool { matches!(self, Self::Projected) }

    /// The shape of the rows of two inputs together. One projected input is enough to read the dates of both as projected.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Projected <==> self is Projected || other is Projected))]
    pub fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Native, Self::Native) => Self::Native,
            _ => Self::Projected,
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Coalesce {
    Forward(usize),
    SkipEmpty,
    Gather,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rows >= 100)))]
pub(crate) fn full(rows: usize) -> bool { rows >= 100 }

/// Forward the first hundred rows in their original batches.
/// Once gathering starts, even a large incoming batch must follow the buffered rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Forward <==> (seen < 100 || (buffered == 0 && len >= 100)),
        out matches Coalesce::Forward(next) ==> next == (
            if seen >= 100 { seen as int }
            else if seen + len > usize::MAX { usize::MAX as int }
            else { seen + len }
        ),
        out is SkipEmpty <==> (seen >= 100 && len == 0),
        out is Gather <==> (seen >= 100 && len > 0 && (buffered > 0 || len < 100)),
))]
pub(crate) fn coalesce(seen: usize, buffered: usize, len: usize) -> Coalesce {
    if !full(seen) { return Coalesce::Forward(seen.saturating_add(len)); }
    if buffered == 0 && full(len) { return Coalesce::Forward(seen); }
    if len == 0 { Coalesce::SkipEmpty } else { Coalesce::Gather }
}

/// A gathered batch keeps one source and span per input page, including the incoming page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (held < usize::MAX && (held + 1) * entry <= usize::MAX),
        out matches Some(bytes) ==> bytes == (held + 1) * entry,
))]
pub(crate) fn gather_inventory(held: usize, entry: usize) -> Option<usize> {
    match held.checked_add(1) {
        Some(count) => count.checked_mul(entry),
        None => None,
    }
}

/// Stop gathering at the first whole page that takes the row count to at least one hundred.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> buffered + incoming <= usize::MAX,
        out matches Some((rows, stop)) ==> (rows == buffered + incoming && (stop <==> buffered + incoming >= 100)),
))]
pub(crate) fn gather_extent(buffered: usize, incoming: usize) -> Option<(usize, bool)> {
    match buffered.checked_add(incoming) {
        Some(rows) => Some((rows, full(rows))),
        None => None,
    }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BindingStep<B, P> {
    Check(B),
    Search(P),
    Missing,
}

/// The first name match shadows every outer binding, even if its definition differs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == wanted@ { BindingStep::Check(binding) }
        else { match parent { Some(p) => BindingStep::Search(p), None => BindingStep::Missing } },
))]
pub(crate) fn binding_step<B, P>(name: &str, wanted: &str, binding: B, parent: Option<P>) -> BindingStep<B, P> {
    if name == wanted { return BindingStep::Check(binding); }
    match parent {
        Some(outer) => BindingStep::Search(outer),
        None => BindingStep::Missing,
    }
}

/// A mismatched definition is a refusal at the matched scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same_plan { Ok(binding) } else { Err(mismatch) },
))]
pub(crate) fn replay_binding<B, E>(binding: B, same_plan: bool, mismatch: E) -> Result<B, E> {
    if same_plan { Ok(binding) } else { Err(mismatch) }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ReplayState<I, T, E> {
    Unopened(I),
    Settled(Result<T, E>),
}

/// Only the first reader takes the input. If dropped during the write it leaves cancellation behind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *old(state) {
        ReplayState::Unopened(input) => out == Some(input) && *final(state) == ReplayState::Settled(Err(cancelled)),
        ReplayState::Settled(answer) => out is None && *final(state) == ReplayState::Settled(answer),
    },
))]
pub(crate) fn begin_replay<I, T, E>(state: &mut ReplayState<I, T, E>, cancelled: E) -> Option<I> {
    let mut previous = ReplayState::Settled(Err(cancelled));
    std::mem::swap(state, &mut previous);
    match previous {
        ReplayState::Unopened(input) => Some(input),
        ReplayState::Settled(answer) => {
            *state = ReplayState::Settled(answer);
            None
        }
    }
}

/// Buffered rows and bytes are charged together, including the descriptor of every page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct ReplaySize {
    pub(crate) rows: usize,
    pub(crate) bytes: usize,
}

/// A saturated counter only fits an unlimited budget.
/// The page crossing either bound goes to the spill file after the buffered prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (
            (limit.rows == usize::MAX || held.rows + page.rows <= limit.rows)
            && (limit.bytes == usize::MAX || held.bytes + page.bytes + header <= limit.bytes)
        ),
        out matches Some(next) ==> (
            next.rows == (if held.rows + page.rows > usize::MAX { usize::MAX as int } else { held.rows + page.rows })
            && next.bytes == (if held.bytes + page.bytes + header > usize::MAX {
                usize::MAX as int
            } else {
                held.bytes + page.bytes + header
            })
        ),
))]
pub(crate) fn retain_page(held: ReplaySize, page: ReplaySize, header: usize, limit: ReplaySize) -> Option<ReplaySize> {
    let rows = held.rows.saturating_add(page.rows);
    let bytes = held.bytes.saturating_add(page.bytes).saturating_add(header);
    if rows > limit.rows || bytes > limit.bytes { None } else { Some(ReplaySize { rows, bytes }) }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ReplayPage<T> {
    Buffer(T, ReplaySize),
    Spill(T),
}

/// The crossing page is the first unbuffered page and must be written with the prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Spill <==> (
        (limit.rows < usize::MAX && held.rows + size.rows > limit.rows)
        || (limit.bytes < usize::MAX && held.bytes + size.bytes + header > limit.bytes)
    ),
    out matches ReplayPage::Spill(crossing) ==> crossing == page,
    out matches ReplayPage::Buffer(kept, next) ==> (
        kept == page
        && next.rows == (if held.rows + size.rows > usize::MAX { usize::MAX as int } else { held.rows + size.rows })
        && next.bytes == (if held.bytes + size.bytes + header > usize::MAX {
            usize::MAX as int
        } else { held.bytes + size.bytes + header })
    ),
))]
pub(crate) fn route_page<T>(page: T, held: ReplaySize, size: ReplaySize, header: usize, limit: ReplaySize) -> ReplayPage<T> {
    match retain_page(held, size, header, limit) {
        Some(next) => ReplayPage::Buffer(page, next),
        None => ReplayPage::Spill(page),
    }
}

/// The indexed page and its exact successor, or end of input.
#[allow(clippy::indexing_slicing, reason = "The index is below the replay length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> at < pages@.len(),
        out matches Some((page, next)) ==> (
            at < pages@.len() && *page == pages@[at as int] && next == at + 1 && next <= pages@.len()
        ),
))]
pub(crate) fn replay_page<T>(pages: &[T], at: usize) -> Option<(&T, usize)> {
    if at < pages.len() { Some((&pages[at], at + 1)) } else { None }
}

/// One right page pairs with every left page in order.
/// A fresh right page always restarts the left replay at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == (!current || at == pages@.len()),
    out.1 is Some <==> (if out.0 { 0int } else { at as int }) < pages@.len(),
    out.1 matches Some((page, next)) ==> (
        0 < next && next <= pages@.len() && *page == pages@[next - 1]
        && next == (if out.0 { 1int } else { at + 1 })
    ),
))]
pub(crate) fn cross_pair<T>(pages: &[T], at: usize, current: bool) -> (bool, Option<(&T, usize)>) {
    let advance = !current || at == pages.len();
    (advance, replay_page(pages, if advance { 0 } else { at }))
}

/// A run returned by columnar picks can borrow this single batch only on page zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        run is None ==> out is None,
        run matches Some((page, span)) ==> (
            if page == 0 && span.end <= rows { out == Some(span) } else { out is None }
        ),
))]
pub(crate) fn key_span(run: Option<(usize, std::ops::Range<usize>)>, rows: usize) -> Option<std::ops::Range<usize>> {
    match run {
        Some((page, span)) if page == 0 && span.end <= rows => Some(span),
        _ => None,
    }
}

/// The retained column inventory and the peak including temporary views.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> width * entry + 256 + width * 256 <= usize::MAX,
        out matches Some((base, peak)) ==> (base == width * entry + 256 && peak == base + width * 256),
))]
pub(crate) fn key_inventory(width: usize, entry: usize) -> Option<(usize, usize)> {
    let columns = match width.checked_mul(entry) {
        Some(bytes) => bytes,
        None => return None,
    };
    let base = match columns.checked_add(256) {
        Some(bytes) => bytes,
        None => return None,
    };
    let views = match width.checked_mul(256) {
        Some(bytes) => bytes,
        None => return None,
    };
    match base.checked_add(views) {
        Some(peak) => Some((base, peak)),
        None => None,
    }
}

/// Temporary descriptor copies and the logical type must fit together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> descriptor * 4 + logical <= usize::MAX,
        out matches Some(bytes) ==> bytes == descriptor * 4 + logical,
))]
pub(crate) fn key_scratch(descriptor: usize, logical: usize) -> Option<usize> {
    match descriptor.checked_mul(4) {
        Some(copies) => copies.checked_add(logical),
        None => None,
    }
}

/// A borrowed slice may hold twice its visible bytes plus one page of slack.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> backing > 2 * visible + 4096,
))]
pub(crate) fn excess_backing(backing: usize, visible: usize) -> bool {
    backing > visible.saturating_add(visible).saturating_add(4096)
}

/// Empty pages are skipped before charging the layout, even with previously retained keys.
/// A small initial batch can stream without asking the layout for a cost.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> rows == 0,
        out matches Some(estimate) ==> (!estimate <==> (seen == 0 && rows < 128)),
))]
pub(crate) fn estimate_distinct(seen: usize, rows: usize) -> Option<bool> {
    if !crate::batches_step::nonempty(rows) { return None; }
    Some(crate::batches_step::estimate_needed(seen, rows))
}

/// Saturation at the machine limit cannot exceed an unlimited budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (limit < usize::MAX && batch + seen * 192 > limit),
))]
pub(crate) fn spill_distinct(seen: usize, batch: usize, limit: usize) -> bool {
    let keys = crate::batches_step::seen_bytes(seen);
    crate::batches_step::spill_required(batch, keys, limit)
}

/// A cross product must fit both the machine and the signed page row count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> left * right <= usize::MAX && left * right <= i32::MAX,
        out matches Some(rows) ==> rows == left * right,
))]
pub(crate) fn product_rows(left: usize, right: usize) -> Option<usize> {
    match left.checked_mul(right) {
        Some(rows) if (rows as u128) <= 2_147_483_647 => Some(rows),
        _ => None,
    }
}

/// Number of columns after appending the dependent columns to their parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> parent + dependent <= usize::MAX,
        out matches Some(width) ==> width == parent + dependent,
))]
pub(crate) fn joined_width(parent: usize, dependent: usize) -> Option<usize> {
    parent.checked_add(dependent)
}

/// Only a populated child needs a one-based index.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum UnnestRun<T> {
    Skip,
    Pad,
    Append(usize, T),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match child {
        None => if outer { Some(UnnestRun::Pad) } else { Some(UnnestRun::Skip) },
        Some(page) => if count < usize::MAX { Some(UnnestRun::Append((count + 1) as usize, page)) } else { None },
    },
))]
pub(crate) fn unnest_run<T>(child: Option<T>, outer: bool, count: usize) -> Option<UnnestRun<T>> {
    match child {
        None if outer => Some(UnnestRun::Pad),
        None => Some(UnnestRun::Skip),
        Some(page) => match crate::batches_step::child_number(count) {
            Some(number) => Some(UnnestRun::Append(number, page)),
            None => None,
        },
    }
}

/// Reserve the full replacement inventory, but extend a full vector only by the additional slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ({
        let next = if capacity == 0 { 1int } else { 2 * capacity };
        let bytes = next * entry + 256;
        out == if next <= usize::MAX && bytes <= usize::MAX {
            Some(((next - capacity) as usize, bytes as usize))
        } else { None }
    }),
))]
pub(crate) fn child_growth(capacity: usize, entry: usize) -> Option<(usize, usize)> {
    let Some(next) = crate::batches_step::next_capacity(capacity) else { return None; };
    let Some(bytes) = next.checked_mul(entry) else { return None; };
    match crate::batches_step::inventory_charge(bytes) {
        Some(charge) => Some((next - capacity, charge)),
        None => None,
    }
}

/// Empty and populated UNNEST pages have the same schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> parent + (if ordinality { 2int } else { 1int }) <= usize::MAX,
        out matches Some(width) ==> width == parent + (if ordinality { 2int } else { 1int }),
))]
pub(crate) fn unnest_width(parent: usize, ordinality: bool) -> Option<usize> {
    joined_width(parent, if ordinality { 2 } else { 1 })
}

/// The ordinal column charges one validity byte per value, the field name and a fixed allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> rows * width + rows + name + 512 <= usize::MAX,
        out matches Some(bytes) ==> bytes == rows * width + rows + name + 512,
))]
pub(crate) fn ordinal_bytes(rows: usize, width: usize, name: usize) -> Option<usize> {
    let values = match rows.checked_mul(width) {
        Some(values) => values,
        None => return None,
    };
    let cells = match values.checked_add(rows) {
        Some(cells) => cells,
        None => return None,
    };
    match cells.checked_add(name) {
        Some(named) => named.checked_add(512),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod expansion_tests {
    use super::*;

    #[test]
    fn gathering_counts_whole_pages_and_checks_both_inventory_bounds() {
        assert_eq!(gather_extent(9, 90), Some((99, false)));
        assert_eq!(gather_extent(9, 91), Some((100, true)));
        assert_eq!(gather_extent(9, 98), Some((107, true)));
        assert_eq!(gather_extent(1, usize::MAX), None);
        assert_eq!(gather_inventory(1, 24), Some(48));
        assert_eq!(gather_inventory(usize::MAX, 0), None);
        assert_eq!(gather_inventory(1, usize::MAX / 2 + 1), None);
    }

    #[test]
    fn a_shadowing_definition_cannot_fall_through_to_an_outer_replay() {
        assert_eq!(binding_step("q", "q", 2, Some(1)), BindingStep::Check(2));
        assert_eq!(binding_step("Q", "q", 2, Some(1)), BindingStep::Search(1));
        assert_eq!(binding_step("Q", "q", 2, None::<u8>), BindingStep::Missing);
        assert_eq!(replay_binding(2, false, 7), Err(7));
        assert_eq!(replay_binding(2, true, 7), Ok(2));
    }

    #[test]
    fn replay_claims_once_and_preserves_cancellation_success_and_failure() {
        let mut state = ReplayState::Unopened(String::from("input"));
        assert_eq!(begin_replay(&mut state, 7).as_deref(), Some("input"));
        assert_eq!(begin_replay(&mut state, 8), None);
        assert_eq!(state, ReplayState::Settled(Err(7)));
        for answer in [Ok(42), Err(9)] {
            state = ReplayState::Settled(answer);
            assert_eq!(begin_replay(&mut state, 8), None);
            assert_eq!(state, ReplayState::Settled(answer));
        }
    }

    #[test]
    fn replay_charges_empty_pages_and_spills_after_either_limit() {
        let held = ReplaySize { rows: 4, bytes: 120 };
        let limit = ReplaySize { rows: 7, bytes: 200 };
        let page = ReplaySize { rows: 3, bytes: 64 };
        assert_eq!(route_page(42, held, page, 16, limit), ReplayPage::Buffer(42, limit));
        assert_eq!(route_page(43, held, page, 17, limit), ReplayPage::Spill(43));
        assert_eq!(route_page(44, limit, page, 0, limit), ReplayPage::Spill(44));
        assert_eq!(retain_page(held, page, 16, limit), Some(limit));
        assert_eq!(retain_page(held, page, 17, limit), None);
        assert_eq!(retain_page(held, ReplaySize { rows: 4, ..page }, 16, limit), None);
        assert_eq!(retain_page(limit, ReplaySize { rows: 0, bytes: 0 }, 1, limit), None);
        let max = ReplaySize { rows: usize::MAX, bytes: usize::MAX };
        assert_eq!(retain_page(held, max, 16, max), Some(max));
        assert_eq!(retain_page(held, max, 16, ReplaySize { bytes: usize::MAX - 1, ..max }), None);
    }

    #[test]
    fn replay_yields_exactly_one_successor_per_page() {
        let pages = [7, 9];
        assert_eq!(replay_page(&pages, 0), Some((&7, 1)));
        assert_eq!(replay_page(&pages, 1), Some((&9, 2)));
        assert_eq!(replay_page(&pages, 2), None);
        assert_eq!(replay_page(&pages, usize::MAX), None);
    }

    #[test]
    fn a_new_right_page_restarts_the_entire_left_replay() {
        let pages = [7, 9];
        assert_eq!(cross_pair(&pages, 0, false), (true, Some((&7, 1))));
        assert_eq!(cross_pair(&pages, 1, true), (false, Some((&9, 2))));
        assert_eq!(cross_pair(&pages, 2, true), (true, Some((&7, 1))));
        assert_eq!(cross_pair(&pages, 1, false), (true, Some((&7, 1))));
        assert_eq!(cross_pair::<usize>(&[], 0, false), (true, None));
    }

    #[test]
    fn borrowed_keys_require_the_right_page_and_a_funded_layout() {
        assert_eq!(key_span(None, 4), None);
        assert_eq!(key_span(Some((0, 2..4)), 4), Some(2..4));
        assert_eq!(key_span(Some((0, 2..5)), 4), None);
        assert_eq!(key_span(Some((1, 2..4)), 4), None);
        assert_eq!(key_inventory(0, usize::MAX), Some((256, 256)));
        assert_eq!(key_inventory(2, 8), Some((272, 784)));
        assert_eq!(key_inventory(1, usize::MAX - 512), Some((usize::MAX - 256, usize::MAX)));
        assert_eq!(key_inventory(1, usize::MAX - 511), None);
        assert_eq!(key_inventory(usize::MAX, 0), None);
        assert_eq!(key_inventory(2, usize::MAX), None);
        assert_eq!(key_scratch(1, usize::MAX - 4), Some(usize::MAX));
        assert_eq!(key_scratch(1, usize::MAX - 3), None);
        assert_eq!(key_scratch(usize::MAX / 4 + 1, 0), None);
    }

    #[test]
    fn slice_slack_has_a_strict_cutoff_and_cannot_wrap() {
        assert!(!excess_backing(4096, 0));
        assert!(!excess_backing(4156, 30));
        assert!(excess_backing(4157, 30));
        assert!(!excess_backing(usize::MAX, usize::MAX / 2));
        assert!(!excess_backing(usize::MAX, usize::MAX));
    }

    #[test]
    fn unnest_skips_or_pads_absence_without_spending_an_index() {
        assert_eq!(unnest_run::<u8>(None, false, usize::MAX), Some(UnnestRun::Skip));
        assert_eq!(unnest_run::<u8>(None, true, usize::MAX), Some(UnnestRun::Pad));
        assert_eq!(unnest_run(Some(42), true, 0), Some(UnnestRun::Append(1, 42)));
        assert_eq!(unnest_run(Some(43), false, usize::MAX - 1), Some(UnnestRun::Append(usize::MAX, 43)));
        assert_eq!(unnest_run(Some(44), true, usize::MAX), None);
    }

    #[test]
    fn child_growth_charges_all_slots_before_the_vector_grows() {
        assert_eq!(child_growth(0, usize::MAX - 256), Some((1, usize::MAX)));
        assert_eq!(child_growth(0, usize::MAX - 255), None);
        assert_eq!(child_growth(4, 10), Some((4, 336)));
        assert_eq!(child_growth(1, usize::MAX), None);
        assert_eq!(child_growth(usize::MAX / 2 + 1, 0), None);
    }

    #[test]
    fn unnest_checks_each_inventory_boundary() {
        use crate::batches_step::*;
        assert_eq!(child_number(0), Some(1));
        assert_eq!(child_number(usize::MAX), None);
        assert_eq!(next_capacity(0), Some(1));
        assert_eq!(next_capacity(usize::MAX / 2 + 1), None);
        assert_eq!(field_charge(usize::MAX - 512), Some(usize::MAX));
        assert_eq!(inventory_charge(usize::MAX - 255), None);
    }

    #[test]
    fn distinct_spills_only_above_budget() {
        assert_eq!(estimate_distinct(1, 0), None);
        assert_eq!(estimate_distinct(0, 127), Some(false));
        assert_eq!(estimate_distinct(0, 128), Some(true));
        assert_eq!(estimate_distinct(1, 1), Some(true));
        assert!(!spill_distinct(1, 8, 200));
        assert!(spill_distinct(1, 9, 200));
        assert!(spill_distinct(usize::MAX, 0, usize::MAX - 1));
        assert!(!spill_distinct(usize::MAX, 0, usize::MAX));
        assert!(!spill_distinct(1, usize::MAX, usize::MAX));
    }

    #[test]
    fn large_batches_cannot_pass_a_buffered_row() {
        assert!(matches!(coalesce(99, 0, 2), Coalesce::Forward(101)));
        assert!(matches!(coalesce(99, 0, usize::MAX), Coalesce::Forward(usize::MAX)));
        assert!(matches!(coalesce(100, 0, 100), Coalesce::Forward(100)));
        assert!(matches!(coalesce(100, 1, 100), Coalesce::Gather));
        assert!(matches!(coalesce(100, 1, 0), Coalesce::SkipEmpty));
        assert!(matches!(coalesce(100, 0, 99), Coalesce::Gather));
    }

    #[test]
    fn product_and_width_have_independent_bounds() {
        assert_eq!(product_rows(usize::MAX, 0), Some(0));
        assert_eq!(product_rows(i32::MAX as usize, 1), Some(i32::MAX as usize));
        assert_eq!(product_rows(i32::MAX as usize, 2), None);
        assert_eq!(joined_width(usize::MAX, 0), Some(usize::MAX));
        assert_eq!(unnest_width(usize::MAX - 1, false), Some(usize::MAX));
        assert_eq!(unnest_width(usize::MAX - 1, true), None);
    }

    #[test]
    fn ordinal_charge_includes_nulls_and_metadata() {
        assert_eq!(ordinal_bytes(2, 4, 3), Some(525));
        assert_eq!(ordinal_bytes(2, 8, 3), Some(533));
        assert_eq!(ordinal_bytes(0, 8, usize::MAX - 512), Some(usize::MAX));
        assert_eq!(ordinal_bytes(1, 8, usize::MAX - 512), None);
        assert_eq!(ordinal_bytes(usize::MAX, 8, 0), None);
    }
}
