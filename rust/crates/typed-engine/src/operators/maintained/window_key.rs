//! The scores and keys that a maintained ranked window ranks by.
//!
//! The window asks two things of them: a lawful order, and a second copy that compares equal to the first ([`Again`]).
//! [`service_ranks_are_ordered`] shows the first of every type that the service gives a window. A score is kept as the
//! word of its bits, so its order is that of `rtdb_value::float_bits` on whole numbers, and the proof reads no float.
//! The Verus area is `ranked_window`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::float_bits;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::{byte_order_keys::byte_strings_are_ordered, comparison::same};
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{group_laws_cmp, obeys_cmp}, prelude::*, std_specs::cmp as orders};

#[cfg(verus_keep_ghost)]
use super::ranked_key::{a_lawful_order_compares_three, decided, lawful_where_three_are, ordered, three};

/// A row's `(id, place)`, by which entries with equal scores rank.
pub type RankedRowKey = (Vec<u8>, Vec<u8>);

/// What can be copied for a second map. A pair has its own copy here: Verus knows no contract of the library's clone of one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Again: Ord + Sized {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures same(*self, out)))]
    fn again(&self) -> Self;
}

/// The bits of a float, in the order of the key relation: -0.0 before 0.0, and every NaN one value after infinity.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FloatWord(pub u64);

/// A `query::Rank` as the window keeps it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RankWord {
    pub score: FloatWord,
    pub cell: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn float_order(a: FloatWord, b: FloatWord) -> Ordering {
    float_bits::key_of(a.0).cmp_spec(&float_bits::key_of(b.0))
}

pub open spec fn cell_order(a: RankWord, b: RankWord) -> Ordering {
    decided(float_order(a.score, b.score), a.cell.cmp_spec(&b.cell))
}

/// WINDOW-KEY-1: the scores and keys of every window of the service have a lawful order. Text, vector and fused windows
/// rank by a float, and spatial ones by a float and a cell.
pub proof fn service_ranks_are_ordered()
    ensures ordered::<FloatWord, RankedRowKey>(), ordered::<RankWord, RankedRowKey>(),
{
    broadcast use group_laws_cmp;
    byte_strings_are_ordered();
    assert(obeys_cmp::<Vec<u8>>());
    assert(obeys_cmp::<(Vec<u8>, Vec<u8>)>());
    assert(obeys_cmp::<u64>());
    assert forall|x: FloatWord, y: FloatWord, z: FloatWord| #[trigger] three(x, y, z) by { three_floats(x, y, z); }
    lawful_where_three_are::<FloatWord>();
    assert forall|x: RankWord, y: RankWord, z: RankWord| #[trigger] three(x, y, z) by {
        three_floats(x.score, y.score, z.score);
        a_lawful_order_compares_three(x.cell, y.cell, z.cell);
    }
    lawful_where_three_are::<RankWord>();
}

proof fn three_floats(a: FloatWord, b: FloatWord, c: FloatWord)
    ensures three(a, b, c),
{
    broadcast use group_laws_cmp;
    a_lawful_order_compares_three(float_bits::key_of(a.0), float_bits::key_of(b.0), float_bits::key_of(c.0));
}

/// WINDOW-KEY-2: two scores tie exactly where their bits are the same or both are a NaN. The two zeros do not tie.
pub proof fn scores_tie_as_one_value(a: FloatWord, b: FloatWord)
    ensures same(a, b) == float_bits::equal(a.0, b.0),
{
    float_bits::classes(a.0, b.0);
}

impl orders::PartialEqSpecImpl for FloatWord {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { float_order(*self, *other) is Equal }
}

impl orders::PartialOrdSpecImpl for FloatWord {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(float_order(*self, *other)) }
}

impl orders::OrdSpecImpl for FloatWord {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { float_order(*self, *other) }
}

impl orders::PartialEqSpecImpl for RankWord {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { cell_order(*self, *other) is Equal }
}

impl orders::PartialOrdSpecImpl for RankWord {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(cell_order(*self, *other)) }
}

impl orders::OrdSpecImpl for RankWord {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { cell_order(*self, *other) }
}
}

impl Ord for FloatWord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == float_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering { float_bits::key(self.0).cmp(&float_bits::key(other.0)) }
}

impl PartialOrd for FloatWord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(float_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl PartialEq for FloatWord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (float_order(*self, *other) is Equal)))]
    fn eq(&self, other: &Self) -> bool { matches!(self.cmp(other), Ordering::Equal) }
}

impl Eq for FloatWord {}

impl Ord for RankWord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cell_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        match self.score.cmp(&other.score) {
            Ordering::Equal => self.cell.cmp(&other.cell),
            decided => decided,
        }
    }
}

impl PartialOrd for RankWord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(cell_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl PartialEq for RankWord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cell_order(*self, *other) is Equal)))]
    fn eq(&self, other: &Self) -> bool { matches!(self.cmp(other), Ordering::Equal) }
}

impl Eq for RankWord {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Again for FloatWord {
    fn again(&self) -> Self { *self }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Again for RankWord {
    fn again(&self) -> Self { *self }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Again for RankedRowKey {
    fn again(&self) -> Self { copy_row_key(self) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == key.0@, out.1@ == key.1@, same(*key, out),
))]
fn copy_row_key(key: &RankedRowKey) -> RankedRowKey {
    let id = key.0.clone();
    let place = key.1.clone();
    #[cfg(verus_keep_ghost)]
    proof! {
        byte_strings_are_ordered();
        assert(id@ =~= key.0@);
        assert(place@ =~= key.1@);
    }
    (id, place)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn words_rank_as_the_floats_do() {
        let floats = [f64::NEG_INFINITY, -1.5, -0.0, 0.0, 1.5, f64::INFINITY, f64::NAN, f64::from_bits(0xfff0_0000_0000_0001)];
        for a in floats {
            for b in floats {
                let (one, other) = (FloatWord(a.to_bits()), FloatWord(b.to_bits()));
                assert_eq!(one.cmp(&other), rtdb_value::float_order::cmp_f64(a, b), "{a} {b}");
                for (cell, next) in [(0, 1), (1, 1), (1, 0)] {
                    let ranks = (RankWord { score: one, cell }, RankWord { score: other, cell: next });
                    assert_eq!(ranks.0.cmp(&ranks.1), one.cmp(&other).then(cell.cmp(&next)), "{a} {cell} {b} {next}");
                }
            }
        }
    }

    #[test]
    fn copying_a_ranked_row_preserves_id_and_place_in_order() {
        for key in [(vec![1, 2], vec![]), (vec![], vec![0, 1]), (vec![0, 255], vec![255, 0])] {
            let copied: RankedRowKey = key.again();
            assert_eq!(copied, key);
        }
    }
}
