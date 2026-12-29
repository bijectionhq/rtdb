//! Whether rows that were sorted by some keys are sorted by the keys that a window asks for.
//!
//! A window that finds its input sorted does not sort it again. That is right where the keys of the window are the first
//! keys of the sort: rows that a list of keys sorts are sorted by each prefix of it. A column of the partition may be sorted
//! in either direction, because the window needs only that equal ones stand together. Verus area `sorted_prefix` checks the
//! code. `physical::WindowInputOrder` reads the plan.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A window needs a nonempty prefix with a slot for every partition and order key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> 0 < (partition as int) + order <= usize::MAX,
        out matches Some(width) ==> width as int == (partition as int) + order,
))]
pub(crate) fn prefix_width(partition: usize, order: usize) -> Option<usize> {
    match partition.checked_add(order) {
        Some(0) | None => None,
        Some(width) => Some(width),
    }
}

/// A window traces its entire partition prefix followed by every direct order column.
/// One computed key disqualifies the whole prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < order@.len() ==> #[trigger] read.requires((&order@[i],)),
    ensures
        out matches Some(keys) ==> {
            &&& keys@.len() > 0
            &&& keys@.len() == partition@.len() + order@.len()
            &&& forall|i: int| 0 <= i < partition@.len() ==> #[trigger] keys@[i] == partition@[i]
            &&& forall|i: int| 0 <= i < order@.len() ==>
                #[trigger] read.ensures((&order@[i],), Some(keys@[partition@.len() + i]))
        },
        out is None ==> partition@.len() + order@.len() == 0
            || partition@.len() + order@.len() > usize::MAX
            || exists|i: int| 0 <= i < order@.len() && #[trigger] read.ensures((&order@[i],), None::<C>),
))]
pub(crate) fn window_columns_step<C: Copy, K, F: Fn(&K) -> Option<C>>(
    partition: &[C], order: &[K], read: F,
) -> Option<Vec<C>> {
    let width = prefix_width(partition.len(), order.len())?;
    let mut keys = Vec::with_capacity(width);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            keys@.len() <= partition@.len(),
            forall|i: int| 0 <= i < keys@.len() ==> #[trigger] keys@[i] == partition@[i],
        decreases partition@.len() - keys@.len(),
    ))]
    while keys.len() < partition.len() {
        let id = partition[keys.len()];
        keys.push(id);
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            width > 0,
            width == partition@.len() + order@.len(),
            at <= order@.len(),
            keys@.len() == partition@.len() + at,
            forall|i: int| 0 <= i < partition@.len() ==> #[trigger] keys@[i] == partition@[i],
            forall|i: int| 0 <= i < order@.len() ==> #[trigger] read.requires((&order@[i],)),
            forall|i: int| 0 <= i < at ==>
                #[trigger] read.ensures((&order@[i],), Some(keys@[partition@.len() + i])),
        decreases order@.len() - at,
    ))]
    while at < order.len() {
        let Some(id) = read(&order[at]) else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(read.ensures((&order@[at as int],), None::<C>)); }
            return None;
        };
        keys.push(id);
        at += 1;
    }
    Some(keys)
}

/// Every key must resolve to a slot and a supported layout in that same slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|i: int| 0 <= i < columns@.len() ==> #[trigger] locate.requires((columns@[i],)),
        forall|slot: usize| #[trigger] bind.requires((slot,)),
    ensures
        out matches Some(keys) ==> {
            &&& keys@.len() == columns@.len()
            &&& forall|i: int| 0 <= i < columns@.len() ==> {
                &&& locate.ensures((columns@[i],), Some(#[trigger] keys@[i].0))
                &&& bind.ensures((keys@[i].0,), Some(keys@[i].1))
            }
        },
        out is None ==> (
            (exists|i: int| 0 <= i < columns@.len() && #[trigger] locate.ensures((columns@[i],), None::<usize>))
            || (exists|i: int, slot: usize| 0 <= i < columns@.len()
                && #[trigger] locate.ensures((columns@[i],), Some(slot)) && bind.ensures((slot,), None::<L>))
        ),
))]
pub(crate) fn window_layouts_step<C: Copy, L, P: Fn(C) -> Option<usize>, B: Fn(usize) -> Option<L>>(
    columns: &[C], locate: P, bind: B,
) -> Option<Vec<(usize, L)>> {
    let mut keys: Vec<(usize, L)> = Vec::with_capacity(columns.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            keys@.len() <= columns@.len(),
            forall|i: int| 0 <= i < columns@.len() ==> #[trigger] locate.requires((columns@[i],)),
            forall|slot: usize| #[trigger] bind.requires((slot,)),
            forall|i: int| 0 <= i < keys@.len() ==> {
                &&& locate.ensures((columns@[i],), Some(#[trigger] keys@[i].0))
                &&& bind.ensures((keys@[i].0,), Some(keys@[i].1))
            },
        decreases columns@.len() - keys@.len(),
    ))]
    while keys.len() < columns.len() {
        let column = columns[keys.len()];
        let Some(slot) = locate(column) else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(locate.ensures((columns@[keys@.len() as int],), None::<usize>)); }
            return None;
        };
        let Some(layout) = bind(slot) else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(locate.ensures((columns@[keys@.len() as int],), Some(slot)));
                assert(bind.ensures((slot,), None::<L>));
            }
            return None;
        };
        keys.push((slot, layout));
    }
    Some(keys)
}

/// A key of a sort.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Key {
    /// The column that it is, or `None` for a computed one.
    pub column: Option<u32>,
    pub descending: bool,
    pub nulls_first: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The key of the sort is the one that is asked for. `directed` says that its direction counts.
pub open spec fn meets(sorted: Key, asked: Key, directed: bool) -> bool {
    &&& asked.column is Some && sorted.column == asked.column
    &&& directed ==> sorted.descending == asked.descending && sorted.nulls_first == asked.nulls_first
}

}

/// Whether the first keys of `sorted` are the keys of `asked`. The first `partition` of them have no direction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (asked@.len() <= sorted@.len()
            && forall|at: int| 0 <= at < asked@.len() ==> meets(#[trigger] sorted@[at], asked@[at], at >= partition)),
))]
pub fn sorted_by(sorted: &[Key], asked: &[Key], partition: usize) -> bool {
    if asked.len() > sorted.len() { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= asked@.len() <= sorted@.len(),
            forall|before: int| 0 <= before < at ==> meets(#[trigger] sorted@[before], asked@[before], before >= partition),
        decreases asked@.len() - at,
    ))]
    while at < asked.len() {
        let (has, wants) = (sorted[at], asked[at]);
        let same_column = match (has.column, wants.column) {
            (Some(has), Some(wants)) => has == wants,
            _ => false,
        };
        let same_direction = has.descending == wants.descending && has.nulls_first == wants.nulls_first;
        if !same_column || (at >= partition && !same_direction) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!meets(sorted@[at as int], asked@[at as int], at >= partition)); }
            return false;
        }
        at = at + 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const fn up(column: u32) -> Key { Key { column: Some(column), descending: false, nulls_first: false } }

    #[test]
    fn window_columns_keep_duplicates_and_stop_at_the_first_computed_key() {
        let read = |key: &Option<u32>| *key;
        assert_eq!(window_columns_step(&[], &[], read), None);
        assert_eq!(window_columns_step(&[4, 2], &[], read), Some(vec![4, 2]));
        assert_eq!(window_columns_step(&[], &[Some(3), Some(1)], read), Some(vec![3, 1]));
        assert_eq!(window_columns_step(&[4, 2], &[Some(2), Some(1)], read), Some(vec![4, 2, 2, 1]));
        assert_eq!(window_columns_step(&[4], &[Some(2), None, Some(1)], |key| {
            assert_ne!(*key, Some(1));
            *key
        }), None);
    }

    #[test]
    fn layouts_keep_repeated_slots_and_stop_at_missing_or_unsupported_keys() {
        let locate = |id| match id { 1 => Some(3), 2 => Some(0), 3 => None, _ => panic!() };
        let bind = |slot| match slot { 3 => Some('a'), 0 => Some('b'), _ => panic!() };
        assert_eq!(window_layouts_step(&[2, 1, 2], locate, bind), Some(vec![(0, 'b'), (3, 'a'), (0, 'b')]));
        assert_eq!(window_layouts_step(&[1, 3, 4], locate, bind), None);
        assert_eq!(window_layouts_step(&[1, 2, 4], locate, |slot| (slot == 3).then_some('a')), None);
    }

    #[test]
    fn prefix_width_is_nonempty_and_never_wraps() {
        assert_eq!(prefix_width(0, 0), None);
        assert_eq!(prefix_width(0, 1), Some(1));
        assert_eq!(prefix_width(3, 0), Some(3));
        assert_eq!(prefix_width(usize::MAX - 1, 1), Some(usize::MAX));
        assert_eq!(prefix_width(usize::MAX, 1), None);
    }

    #[test]
    fn a_window_reads_an_input_that_is_sorted_by_its_keys_first() {
        let sorted = [up(1), up(2), up(3)];
        assert!(sorted_by(&sorted, &[up(1), up(2)], 1));
        assert!(!sorted_by(&sorted, &[up(2)], 0) && !sorted_by(&sorted, &[up(1), up(3)], 1));
        assert!(!sorted_by(&sorted[..1], &[up(1), up(2)], 1));
        let computed = Key { column: None, ..up(1) };
        assert!(!sorted_by(&[computed], &[computed], 1), "two computed keys may differ");
    }

    #[test]
    fn only_a_key_of_the_partition_has_no_direction() {
        let down = Key { descending: true, ..up(1) };
        assert!(sorted_by(&[down], &[up(1)], 1) && !sorted_by(&[down], &[up(1)], 0));
        assert!(!sorted_by(&[Key { nulls_first: true, ..up(1) }], &[up(1)], 0));
    }
}
