//! What the writes of a group do to the mark of one index section of a live segment.
//!
//! The mark says that every write of rows of the table since the section's generation derived the section. A read or a flush
//! that trusts a wrong mark leaves out a row. [`after`] is the step of one write and [`over`] the steps of a group in apply
//! order. A record that is replayed alone is a group of one, so a head that was opened again has the marks of the head
//! before it.
//!
//! The Verus area `section_group` mounts this file and proves it over the rule of [`crate::section_status`].

#![allow(unexpected_cfgs)]

use crate::section_status::{leaves_gap, marked, segment_covers};
#[cfg(verus_keep_ghost)]
use crate::section_status::{marked_spec, segment_covers_spec};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One section of a live segment, without its entries.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Mark {
    /// Every write of rows of the table in the generation derived the section.
    pub(super) complete: bool,
    /// Where the segment last took rows of the table.
    pub(super) last_rows_at: Option<u64>,
}

/// What one write is to the section.
#[derive(Clone, Copy)]
pub(super) struct Seen {
    pub(super) position: u64,
    /// It wrote rows of the section's table.
    pub(super) wrote_rows: bool,
    /// It derived the section.
    pub(super) indexed: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn stepped(mark: Mark, seen: Seen, generation: u64) -> Mark {
    Mark {
        complete: if seen.indexed || seen.wrote_rows {
            marked_spec(mark.last_rows_at, mark.complete, seen.indexed, seen.position, generation)
        } else {
            mark.complete
        },
        last_rows_at: if seen.wrote_rows { Some(seen.position) } else { mark.last_rows_at },
    }
}

/// The mark after the writes `seen`, one after another.
#[verifier::opaque]
pub(super) open spec fn run(mark: Mark, seen: Seq<Seen>, generation: u64) -> Mark
    decreases seen.len(),
{
    if seen.len() == 0 { mark } else { stepped(run(mark, seen.drop_last(), generation), seen.last(), generation) }
}

/// `seen` is what `see` tells of each of `writes`.
pub(super) open spec fn told<W, See: Fn(&W) -> Seen>(writes: Seq<W>, see: See, seen: Seq<Seen>) -> bool {
    &&& seen.len() == writes.len()
    &&& forall|i: int| 0 <= i < writes.len() ==> call_ensures(see, (&#[trigger] writes[i],), seen[i])
}

}

/// The mark after one write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stepped(mark, seen, generation)))]
pub(super) fn after(mark: Mark, seen: Seen, generation: u64) -> Mark {
    let Seen { position, wrote_rows, indexed } = seen;
    let complete = if indexed {
        marked(mark.last_rows_at, mark.complete, true, position, generation)
    } else {
        mark.complete && !leaves_gap(mark.complete, wrote_rows, false, position, generation)
    };
    Mark { complete, last_rows_at: if wrote_rows { Some(position) } else { mark.last_rows_at } }
}

/// The mark after each of `writes`, in apply order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|write: &W| #[trigger] call_requires(see, (write,)),
    ensures exists|seen: Seq<Seen>| #[trigger] told(writes@, see, seen) && out == run(mark, seen, generation),
))]
pub(super) fn over<W, See: Fn(&W) -> Seen>(mark: Mark, generation: u64, writes: &[W], see: See) -> Mark {
    let mut out = mark;
    let mut next: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost mut all: Seq<Seen> = Seq::empty(); }
    #[cfg(verus_keep_ghost)]
    proof! { assert(run(mark, all, generation) == mark) by { reveal(run); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= writes@.len(), all.len() == next,
            forall|write: &W| #[trigger] call_requires(see, (write,)),
            forall|i: int| 0 <= i < next ==> call_ensures(see, (&#[trigger] writes@[i],), all[i]),
            out == run(mark, all, generation),
        decreases writes@.len() - next,
    ))]
    while next < writes.len() {
        let seen = see(&writes[next]);
        out = after(out, seen, generation);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.push(seen).drop_last() =~= all);
            assert(all.push(seen).last() == seen);
            assert(run(mark, all.push(seen), generation) == stepped(run(mark, all, generation), seen, generation)) by {
                reveal(run);
            }
            all = all.push(seen);
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(told(writes@, see, all)); }
    out
}

/// Whether the section is complete in one segment that holds the rows of two. A gap in either one stays a gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (segment_covers_spec(older.last_rows_at, older.complete, generation)
        && segment_covers_spec(newer.last_rows_at, newer.complete, generation)),
))]
pub(super) fn joined(older: Mark, newer: Mark, generation: u64) -> bool {
    segment_covers(older.last_rows_at, older.complete, generation) && segment_covers(newer.last_rows_at, newer.complete, generation)
}

/// Whether a read of the section at `cut` asks the segment that starts at `first`: it starts at or below the cut and took rows
/// of the generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (first is Some && first->0 <= cut && !segment_covers_spec(mark.last_rows_at, false, generation)),
))]
pub(super) fn asked(first: Option<u64>, mark: Mark, generation: u64, cut: u64) -> bool {
    match first {
        Some(first) => first <= cut && !segment_covers(mark.last_rows_at, false, generation),
        None => false,
    }
}

/// Reading and installing a section consume one slot for the same segment.
/// A complete section wins even when the segment also holds rows for a rebuild.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held is Some ==> out == held,
    held is None ==> out == rebuild,
    out is None <==> held is None && rebuild is None,
))]
pub(super) fn section_source<T>(held: Option<T>, rebuild: Option<T>) -> Option<T> {
    match held {
        Some(section) => Some(section),
        None => rebuild,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn reading_and_placing_skip_only_a_segment_without_either_source() {
        assert_eq!(section_source(Some(1), Some(2)), Some(1));
        assert_eq!(section_source(Some(1), None), Some(1));
        assert_eq!(section_source(None, Some(2)), Some(2));
        assert_eq!(section_source::<u8>(None, None), None);
    }

    #[test]
    fn a_joined_section_is_complete_only_without_a_gap_in_either() {
        let (whole, older_rows, gap) = (
            Mark { complete: true, last_rows_at: Some(7) }, Mark { complete: false, last_rows_at: Some(4) }, Mark { complete: false, last_rows_at: Some(6) },
        );
        assert!(joined(whole, whole, 5) && joined(older_rows, whole, 5));
        assert!(!joined(gap, whole, 5) && !joined(whole, gap, 5));
        assert!(asked(Some(3), gap, 5, 3) && !asked(Some(4), gap, 5, 3) && !asked(Some(3), older_rows, 5, 3) && !asked(None, gap, 5, 3));
    }

    #[test]
    fn a_group_marks_a_section_as_its_writes_one_by_one() {
        let writes: Vec<_> = (0..64_u64).map(|bits| Seen {
            position: 3 + bits % 8, wrote_rows: bits & 8 != 0 || bits & 16 != 0, indexed: bits & 16 != 0 || bits & 32 != 0,
        }).collect();
        for complete in [false, true] {
            for group in writes.chunks(8) {
                let start = Mark { complete, last_rows_at: Some(4) };
                let single = group.iter().fold(start, |mark, &write| over(mark, 6, &[write], |&seen| seen));
                assert_eq!(over(start, 6, group, |&seen| seen), single);
            }
        }
    }
}
