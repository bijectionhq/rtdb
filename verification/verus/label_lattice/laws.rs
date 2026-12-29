// What a read relies on when it passes over a page by its labels.

use crate::entry::{PageZoneMap, EMPTY};
use crate::label_slots::{marks_in, slot};
use crate::lattice::{laid, read_lattice, write_lattice, CompiledLabelLattice, UNLABELED};
use crate::tag_marks::Tag;
use vstd::prelude::*;

verus! {

proof fn no_slot_has_no_mark(stems: Seq<Tag>, count: int)
    ensures marks_in(stems, 0u128, count) == 0,
    decreases count,
{
    reveal(marks_in);
    if count > 0 {
        let at = (count - 1) as u128;
        assert(0u128 & (1u128 << at) == 0u128) by (bit_vector);
        assert(!slot(0u128, count - 1));
        no_slot_has_no_mark(stems, count - 1);
    }
}

/// LABEL-LATTICE-1: a page whose summary says that each of its rows has a label is never read back without one. So no
/// clause passes over it because its slots are missing.
fn a_labelled_page_keeps_a_label(stored: &[u8], summaries: &[PageZoneMap], at: Ghost<int>)
    requires
        0 <= at@ < summaries@.len(),
        summaries@[at@].flags & EMPTY == 0, summaries@[at@].flags & UNLABELED == 0,
{
    let mut rest = stored;
    if let Ok(CompiledLabelLattice::Compact { stems, pages }) = read_lattice(&mut rest, summaries) {
        proof {
            no_slot_has_no_mark((*stems).list(), (*stems).list().len() as int);
            assert(pages@[at@].of(*stems));
        }
        assert(pages@[at@].all() != 0);
    }
}

/// M59 / LABEL-LATTICE-2. Every accepted lattice rewrites at any output offset.
/// The rewritten span followed by the unread suffix reconstructs the original input.
fn what_is_read_is_written_back(stored: &[u8], summaries: &[PageZoneMap], mut again: Vec<u8>) {
    let mut rest = stored;
    let ghost prefix = again@;
    if let Ok(lattice) = read_lattice(&mut rest, summaries) {
        let result = write_lattice(&lattice, &mut again);
        assert(result is Ok);
        assert(again@ == prefix + laid(lattice));
        assert(again@.take(prefix.len() as int) =~= prefix);
        assert(again@.skip(prefix.len() as int) =~= laid(lattice));
        assert(stored@ == again@.skip(prefix.len() as int) + rest@);
    } else {
        assert(rest@ == stored@);
    }
}

}
