//! A read that takes blocks by their creation shows each sample exactly from the version that wrote it.

use crate::block_dates::{dated, mask_refusal, origin_fits, repeat, succeeds, Repeat, Shape};
use crate::coord::Version;
use vstd::prelude::*;

verus! {

/// BLOCK-DATES-1: where the dates of a sample are admitted, each cut that a read may ask for, at or above the retained floor,
/// shows the block exactly where it is at or above the version that wrote the sample.
fn a_block_shows_its_samples_from_the_version_that_wrote_them(
    origin: Version, registered_at: Version, prior: Option<Version>, created_at: Version, retained_floor: u64,
    cut: Version,
) -> (admitted: bool)
    ensures
        admitted && retained_floor <= cut.0 ==> (origin.0 <= cut.0 <==> created_at.0 <= cut.0),
{
    origin_fits(origin, registered_at, prior, created_at, retained_floor)
}

/// Whether every sample of one block is admitted.
fn all_fit(origins: &Vec<Version>, prior: Option<Version>, created_at: Version, retained_floor: u64) -> (admitted: bool)
    ensures
        admitted ==> forall|i: int| 0 <= i < origins@.len()
            ==> dated((#[trigger] origins@[i]).0 as int, 0, prior, created_at.0 as int, retained_floor as int),
{
    let mut next = 0;
    while next < origins.len()
        invariant
            next <= origins@.len(),
            forall|i: int| 0 <= i < next
                ==> dated((#[trigger] origins@[i]).0 as int, 0, prior, created_at.0 as int, retained_floor as int),
        decreases origins@.len() - next,
    {
        if !origin_fits(origins[next], Version(0), prior, created_at, retained_floor) { return false; }
        next += 1;
    }
    true
}

/// BLOCK-DATES-2: a block is `(created_at, origins)` and has a sample. Where each block is admitted behind the one before
/// it, every sample of a block was written after every sample of the blocks before it, so no version is split over two.
fn a_later_block_holds_only_later_samples(blocks: &Vec<(Version, Vec<Version>)>, retained_floor: u64) -> (admitted: bool)
    requires forall|g: int| 0 <= g < blocks@.len() ==> (#[trigger] blocks@[g]).1@.len() > 0,
    ensures
        admitted ==> forall|f: int, g: int, a: int, b: int| 0 <= f < g < blocks@.len()
            && 0 <= a < blocks@[f].1@.len() && 0 <= b < blocks@[g].1@.len()
            ==> (#[trigger] blocks@[f].1@[a]).0 < (#[trigger] blocks@[g].1@[b]).0,
{
    let mut prior: Option<Version> = None;
    let mut next = 0;
    while next < blocks.len()
        invariant
            next <= blocks@.len(),
            (next == 0) == (prior is None),
            forall|g: int| 0 <= g < blocks@.len() ==> (#[trigger] blocks@[g]).1@.len() > 0,
            match prior {
                Some(prior) => forall|f: int, a: int| 0 <= f < next && 0 <= a < blocks@[f].1@.len()
                    ==> (#[trigger] blocks@[f].1@[a]).0 <= prior.0,
                None => true,
            },
            forall|f: int, g: int, a: int, b: int| 0 <= f < g < next
                && 0 <= a < blocks@[f].1@.len() && 0 <= b < blocks@[g].1@.len()
                ==> (#[trigger] blocks@[f].1@[a]).0 < (#[trigger] blocks@[g].1@[b]).0,
        decreases blocks@.len() - next,
    {
        let created_at = blocks[next].0;
        if !all_fit(&blocks[next].1, prior, created_at, retained_floor) { return false; }
        proof {
            // The block has a sample, which lies behind the prior block and at or below its own creation.
            let first = blocks@[next as int].1@[0];
            assert(dated(first.0 as int, 0, prior, created_at.0 as int, retained_floor as int));
        }
        prior = Some(created_at);
        next += 1;
    }
    true
}

/// BLOCK-DATES-3: an admitted mask hides nothing at a cut that does not show its block, and names only rows of the block.
fn a_mask_hides_only_what_its_block_shows(created_at: Version, row_count: usize, committed_at: Version, greatest: Option<u32>, row: u32, cut: Version) -> (admitted: bool)
    ensures
        admitted && committed_at.0 <= cut.0 ==> created_at.0 <= cut.0,
        admitted && greatest is Some && row <= greatest->Some_0 ==> row < row_count,
{
    match mask_refusal(created_at, row_count, committed_at, greatest) { None => true, Some(_) => false }
}

/// The rows that a block hides: those of the base at every cut, and those of each dated mask from its version on.
pub(crate) ghost struct Masks {
    pub base: Set<u32>,
    pub dated: Seq<(Version, Set<u32>)>,
}

impl Masks {
    pub(crate) open spec fn hides(self, row: u32, cut: Version) -> bool {
        self.base.contains(row)
            || exists|i: int| 0 <= i < self.dated.len() && (#[trigger] self.dated[i]).0.0 <= cut.0 && self.dated[i].1.contains(row)
    }
}

/// BLOCK-DATES-4: a held block that takes the dated masks of its repeat hides at each cut what one of the two hides there, so a
/// repeat takes no sample out of a cut without a mask that is dated at or below it.
fn a_merged_repeat_hides_what_one_of_the_two_hides(
    held: Shape, again: Shape, same_source: bool, base_held: bool, Ghost(ours): Ghost<Masks>, Ghost(theirs): Ghost<Masks>,
) -> (out: Repeat)
    requires base_held == theirs.base.subset_of(ours.base),
    ensures
        out matches Repeat::Merges ==> held == again && forall|row: u32, cut: Version|
            #[trigger] (Masks { base: ours.base, dated: ours.dated + theirs.dated }).hides(row, cut)
                == (ours.hides(row, cut) || theirs.hides(row, cut)),
{
    let out = repeat(held, again, same_source, base_held);
    proof {
        let both = Masks { base: ours.base, dated: ours.dated + theirs.dated };
        let count = ours.dated.len() as int;
        if base_held {
            assert forall|row: u32, cut: Version| #[trigger] both.hides(row, cut) == (ours.hides(row, cut) || theirs.hides(row, cut)) by {
                assert forall|i: int| 0 <= i < ours.dated.len() implies #[trigger] ours.dated[i] == both.dated[i] by {}
                assert forall|i: int| 0 <= i < theirs.dated.len() implies #[trigger] theirs.dated[i] == both.dated[count + i] by {}
                if both.hides(row, cut) && !both.base.contains(row) {
                    let i = choose|i: int| 0 <= i < both.dated.len() && (#[trigger] both.dated[i]).0.0 <= cut.0 && both.dated[i].1.contains(row);
                    if i < count { assert(ours.dated[i] == both.dated[i]); } else { assert(theirs.dated[i - count] == both.dated[i]); }
                }
            }
        }
    }
    out
}

/// One held sample of a start: the creation of its block, and the first version whose cuts no longer show it.
pub(crate) struct Held {
    pub created_at: Version,
    pub hidden_from: Option<Version>,
}

impl Held {
    pub(crate) open spec fn shown(self, cut: Version) -> bool {
        self.created_at.0 <= cut.0 && (self.hidden_from matches Some(from) ==> cut.0 < from.0)
    }
}

/// BLOCK-DATES-5: the samples of one start stand in the order of their blocks. Where each is admitted behind the one before it,
/// no cut shows two of them, so a read finds one value for each start.
fn no_cut_shows_two_samples_of_one_start(chain: &Vec<Held>) -> (admitted: bool)
    requires forall|f: int, g: int| 0 <= f < g < chain@.len() ==> (#[trigger] chain@[f]).created_at.0 < (#[trigger] chain@[g]).created_at.0,
    ensures
        admitted ==> forall|f: int, g: int, cut: Version| 0 <= f < g < chain@.len()
            ==> !(#[trigger] chain@[f].shown(cut) && #[trigger] chain@[g].shown(cut)),
{
    let mut next = 0;
    while next < chain.len()
        invariant
            next <= chain@.len(),
            forall|f: int, g: int| 0 <= f < g < chain@.len() ==> (#[trigger] chain@[f]).created_at.0 < (#[trigger] chain@[g]).created_at.0,
            forall|f: int, g: int| 0 <= f < g < next ==> (#[trigger] chain@[f]).hidden_from is Some
                && chain@[f].hidden_from->Some_0.0 <= (#[trigger] chain@[g]).created_at.0,
        decreases chain@.len() - next,
    {
        let created_at = chain[next].created_at;
        let before_hidden = if next == 0 { None } else {
            Some(match chain[next - 1].hidden_from { Some(from) => from.0 <= created_at.0, None => false })
        };
        if !succeeds(before_hidden) { return false; }
        proof {
            assert forall|f: int, g: int| 0 <= f < g < next + 1 implies (#[trigger] chain@[f]).hidden_from is Some
                && chain@[f].hidden_from->Some_0.0 <= (#[trigger] chain@[g]).created_at.0 by {
                if g == next && f < next - 1 {
                    // The sample before is hidden from its own successor on, which was created earlier.
                    assert(chain@[f].hidden_from->Some_0.0 <= chain@[next - 1].created_at.0);
                    assert(chain@[next - 1].created_at.0 < chain@[g].created_at.0);
                }
            }
        }
        next += 1;
    }
    true
}

}
