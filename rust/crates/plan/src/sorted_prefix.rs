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
