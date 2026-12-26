//! What a maintained ranked watch shows, and the digest that says whether it changed.
//!
//! The digest is of the snapshot itself, with each row in the place of its own digest (`maintained/ranked_state.rs`
//! `row_digest`). Every part is taken apart by a pattern that names all its fields, never with `..`, so a field added to
//! the snapshot does not compile until it is written here. Each part follows its length or has a fixed one, so equal bytes
//! are of equal answers (`equal_bytes_show_equal_answers`). The Verus area is `ranked_answer`.

#![allow(unexpected_cfgs)]

use rtdb_value::{float_bits, framing::Framing, hash::Digest, hashing::Hashing};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::{
    big_endian,
    framing::{all, count_layout, count_word, each, each_push, framed_ends, framed_layout, half, half_binds, joined_layout, many_layout, word},
    hashing::sha256,
};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::{layout_step::{self, Shape}, leaf};
use crate::{
    maintained::{
        fused_top_k::FusedTopEntry,
        text_top_k::{TextCorpusMode, TextStatistics},
        top_k::ExactVectorCounter,
    },
    model::{F64, Row, TableName},
    read::AdapterOrigin,
};

/// Canonical `(row, origin)` entry preserved inside native maintained ranked state so
/// callers retain row commit provenance (`_pos`) without side maps or re-reads.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
pub struct RankedEntry<R = Row> {
    pub row: R,
    /// Of the version held when the snapshot was made. A projection can exclude it from the comparison
    /// ([`crate::maintained::RankedProjection::include_origin`]), and then it may be older than the answer.
    pub origin: AdapterOrigin,
}

/// Complete materialised top-`limit` snapshot emitted by [`crate::maintained::MaintainedRankedState::snapshot_answer`].
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
pub enum RankedSnapshot<R = Row> {
    Spatial {
        entries: Vec<(RankedEntry<R>, F64)>,
        truncated: bool,
    },
    Vector {
        entries: Vec<(RankedEntry<R>, F64)>,
        truncated: bool,
        /// The counters at the current cut where the leg tracks them, else those of the seed.
        served: ExactVectorCounter,
    },
    Text {
        entries: Vec<(RankedEntry<R>, F64)>,
        truncated: bool,
        mode: TextCorpusMode,
        /// `None` where the projection leaves them out ([`crate::maintained::RankedProjection::include_statistics`]).
        statistics: Option<TextStatistics>,
    },
    Fused {
        /// Pre-`require_all` top-`limit` fused window (ordered by `RankOrder::Fused`),
        /// matching RTDB `fuse_rank` before host `require_all` filtering so direct-answer
        /// delivery preserves exact `observe_fact_content` / `txn.admit_read` parity (`F06-01`).
        entries: Vec<FusedTopEntry<RankedEntry<R>>>,
        /// True iff pre-`require_all` fused candidates exceeded `limit`.
        pre_require_all_truncated: bool,
        leg_truncated: Vec<bool>,
        /// Per vector leg, as `served` of [`Self::Vector`].
        leg_served: Vec<Option<ExactVectorCounter>>,
    },
    JoinedLeft {
        left: Box<RankedSnapshot<R>>,
        left_complete: bool,
    },
    Joined {
        left: Box<RankedSnapshot<R>>,
        /// Joined `(left_ordinal, right_entry)` pairs in exact left-rank, right-index order,
        /// where `left_ordinal` indexes into the post-`require_all` left ranking hits.
        pairs: Vec<(usize, Option<RankedEntry<R>>)>,
        /// Number of settled left hits that produced no pair (`Inner`/`Semi` unmatched, `Anti` matched).
        omitted: u64,
        /// True iff additional pairs exist past `pair_limit` (caller must fall back to Store
        /// to seal a real continuation rather than synthesizing one).
        has_more: bool,
        left_complete: bool,
    },
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Coded {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T> Coded for T {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// A value whose bytes say what it is and where they end.
pub trait Coded: Sized {
    spec fn code(self) -> Seq<u8>;

    /// Whether a reader takes the two values for one.
    spec fn same(self, other: Self) -> bool;

    /// Whatever follows them, the bytes of two values are equal only where the values are the same.
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>)
        requires a.code() + x == b.code() + y,
        ensures a.same(b), x == y;
}

/// A tag and what follows it, written after `held`.
proof fn a_tag_leads(held: Seq<u8>, tag: u8, rest: Seq<u8>)
    ensures (held + seq![tag]) + rest == held + (seq![tag] + rest),
{
    assert((held + seq![tag]) + rest =~= held + (seq![tag] + rest));
}

proof fn a_tag_ends(a: u8, b: u8, rest: Seq<u8>, other: Seq<u8>, x: Seq<u8>, y: Seq<u8>)
    requires (seq![a] + rest) + x == (seq![b] + other) + y,
    ensures a == b, rest + x == other + y,
{
    let (left, right) = ((seq![a] + rest) + x, (seq![b] + other) + y);
    assert(left[0] == a && right[0] == b);
    assert(left.skip(1) =~= rest + x && right.skip(1) =~= other + y);
}

impl Coded for bool {
    open spec fn code(self) -> Seq<u8> { seq![if self { 1u8 } else { 0u8 }] }
    open spec fn same(self, other: Self) -> bool { self == other }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        let none = Seq::<u8>::empty();
        assert((seq![a.code()[0]] + none) + x =~= a.code() + x && (seq![b.code()[0]] + none) + y =~= b.code() + y);
        a_tag_ends(a.code()[0], b.code()[0], none, none, x, y);
        assert(Seq::<u8>::empty() + x =~= x && Seq::<u8>::empty() + y =~= y);
    }
}

impl Coded for u8 {
    open spec fn code(self) -> Seq<u8> { seq![self] }
    open spec fn same(self, other: Self) -> bool { self == other }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        let none = Seq::<u8>::empty();
        assert((seq![a] + none) + x =~= a.code() + x && (seq![b] + none) + y =~= b.code() + y);
        a_tag_ends(a, b, none, none, x, y);
        assert(Seq::<u8>::empty() + x =~= x && Seq::<u8>::empty() + y =~= y);
    }
}

impl Coded for u32 {
    open spec fn code(self) -> Seq<u8> { half(self) }
    open spec fn same(self, other: Self) -> bool { self == other }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        let (left, right) = (half(a) + x, half(b) + y);
        assert(left.take(4) =~= half(a) && right.take(4) =~= half(b));
        half_binds(a, b);
        assert(left.skip(4) =~= x && right.skip(4) =~= y);
    }
}

impl Coded for u64 {
    open spec fn code(self) -> Seq<u8> { word(self) }
    open spec fn same(self, other: Self) -> bool { self == other }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) { big_endian::ends(a, b, x, y); }
}

impl Coded for usize {
    open spec fn code(self) -> Seq<u8> { word(self as u64) }
    open spec fn same(self, other: Self) -> bool { self == other }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) { big_endian::ends(a as u64, b as u64, x, y); }
}

impl Coded for i128 {
    open spec fn code(self) -> Seq<u8> { word(((self as u128) >> 64u128) as u64) + word(self as u64) }
    open spec fn same(self, other: Self) -> bool { self == other }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        let (high, low) = (((a as u128) >> 64u128) as u64, a as u64);
        let (other_high, other_low) = (((b as u128) >> 64u128) as u64, b as u64);
        assert(a.code() + x =~= word(high) + (word(low) + x));
        assert(b.code() + y =~= word(other_high) + (word(other_low) + y));
        big_endian::ends(high, other_high, word(low) + x, word(other_low) + y);
        big_endian::ends(low, other_low, x, y);
        assert(a == b) by (bit_vector)
            requires ((a as u128) >> 64u128) as u64 == ((b as u128) >> 64u128) as u64, a as u64 == b as u64;
    }
}

impl Coded for F64 {
    open spec fn code(self) -> Seq<u8> { word(float_bits::canonical_of(self.0)) }
    open spec fn same(self, other: Self) -> bool { float_bits::equal(self.0, other.0) }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        big_endian::ends(float_bits::canonical_of(a.0), float_bits::canonical_of(b.0), x, y);
        float_bits::classes(a.0, b.0);
    }
}

impl Coded for leaf::Text {
    open spec fn code(self) -> Seq<u8> { framed_layout(leaf::text_bytes(self)) }
    open spec fn same(self, other: Self) -> bool { leaf::text_bytes(self) == leaf::text_bytes(other) }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        leaf::a_text_fits(a);
        leaf::a_text_fits(b);
        framed_ends(leaf::text_bytes(a), leaf::text_bytes(b), x, y);
    }
}

impl<const N: usize> Coded for [u8; N] {
    open spec fn code(self) -> Seq<u8> { self@ }
    open spec fn same(self, other: Self) -> bool { self@ == other@ }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        assert(a@.len() == N && b@.len() == N);
        let (left, right) = (a@ + x, b@ + y);
        assert(left.take(N as int) =~= a@ && right.take(N as int) =~= b@);
        assert(left.skip(N as int) =~= x && right.skip(N as int) =~= y);
    }
}

impl<T: Coded> Coded for Option<T> {
    open spec fn code(self) -> Seq<u8> {
        match self { None => seq![0u8] + Seq::empty(), Some(held) => seq![1u8] + held.code() }
    }
    open spec fn same(self, other: Self) -> bool {
        match (self, other) { (None, None) => true, (Some(held), Some(beside)) => held.same(beside), _ => false }
    }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        let rest = |of: Self| match of { None => Seq::<u8>::empty(), Some(held) => held.code() };
        let tag = |of: Self| if of is None { 0u8 } else { 1u8 };
        assert(a.code() =~= seq![tag(a)] + rest(a) && b.code() =~= seq![tag(b)] + rest(b));
        a_tag_ends(tag(a), tag(b), rest(a), rest(b), x, y);
        match (a, b) {
            (Some(held), Some(beside)) => T::ends(held, beside, x, y),
            _ => { assert(Seq::<u8>::empty() + x =~= x && Seq::<u8>::empty() + y =~= y); }
        }
    }
}

impl<A: Coded, B: Coded> Coded for (A, B) {
    open spec fn code(self) -> Seq<u8> { self.0.code() + self.1.code() }
    open spec fn same(self, other: Self) -> bool { self.0.same(other.0) && self.1.same(other.1) }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        assert(a.code() + x =~= a.0.code() + (a.1.code() + x));
        assert(b.code() + y =~= b.0.code() + (b.1.code() + y));
        A::ends(a.0, b.0, a.1.code() + x, b.1.code() + y);
        B::ends(a.1, b.1, x, y);
    }
}

pub open spec fn one<T: Coded>() -> spec_fn(T) -> Seq<u8> { |item: T| item.code() }

proof fn items_end<T: Coded>(a: Seq<T>, b: Seq<T>, x: Seq<u8>, y: Seq<u8>)
    requires a.len() == b.len(), joined_layout(all(a, one::<T>())) + x == joined_layout(all(b, one::<T>())) + y,
    ensures forall|i: int| 0 <= i < a.len() ==> (#[trigger] a[i]).same(b[i]), x == y,
    decreases a.len(),
{
    let (codes, others) = (all(a, one::<T>()), all(b, one::<T>()));
    if a.len() == 0 {
        assert(joined_layout(codes) + x =~= x && joined_layout(others) + y =~= y);
    } else {
        let (rest, beside) = (a.drop_first(), b.drop_first());
        assert(codes.drop_first() =~= all(rest, one::<T>()));
        assert(others.drop_first() =~= all(beside, one::<T>()));
        let (tail, other) = (joined_layout(codes.drop_first()), joined_layout(others.drop_first()));
        assert(joined_layout(codes) + x =~= a[0].code() + (tail + x));
        assert(joined_layout(others) + y =~= b[0].code() + (other + y));
        T::ends(a[0], b[0], tail + x, other + y);
        items_end(rest, beside, x, y);
        assert forall|i: int| 0 <= i < a.len() implies (#[trigger] a[i]).same(b[i]) by {
            if i > 0 { assert(rest[i - 1] == a[i] && beside[i - 1] == b[i]); }
        }
    }
}

impl<T: Coded> Coded for Vec<T> {
    open spec fn code(self) -> Seq<u8> { many_layout(all(self@, one::<T>())) }
    open spec fn same(self, other: Self) -> bool {
        self@.len() == other@.len() && forall|i: int| 0 <= i < self@.len() ==> (#[trigger] self@[i]).same(other@[i])
    }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        assert(a.len() == a@.len() && b.len() == b@.len());
        let (tail, other) = (joined_layout(all(a@, one::<T>())), joined_layout(all(b@, one::<T>())));
        count_word(a.len() as u64);
        count_word(b.len() as u64);
        assert(a.code() + x =~= word(a.len() as u64) + (tail + x));
        assert(b.code() + y =~= word(b.len() as u64) + (other + y));
        big_endian::ends(a.len() as u64, b.len() as u64, tail + x, other + y);
        items_end(a@, b@, x, y);
    }
}

impl Coded for AdapterOrigin {
    open spec fn code(self) -> Seq<u8> {
        match self {
            AdapterOrigin::Committed { database, position } => seq![1u8] + (database, position).code(),
            AdapterOrigin::Staged => seq![2u8] + Seq::empty(),
        }
    }
    open spec fn same(self, other: Self) -> bool {
        match (self, other) {
            (AdapterOrigin::Committed { database, position }, AdapterOrigin::Committed { database: beside, position: at }) =>
                database.same(beside) && position == at,
            (AdapterOrigin::Staged, AdapterOrigin::Staged) => true,
            _ => false,
        }
    }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        let rest = |of: Self| match of {
            AdapterOrigin::Committed { database, position } => (database, position).code(),
            AdapterOrigin::Staged => Seq::<u8>::empty(),
        };
        let tag = |of: Self| if of is Staged { 2u8 } else { 1u8 };
        assert(a.code() =~= seq![tag(a)] + rest(a) && b.code() =~= seq![tag(b)] + rest(b));
        a_tag_ends(tag(a), tag(b), rest(a), rest(b), x, y);
        match (a, b) {
            (AdapterOrigin::Committed { database, position }, AdapterOrigin::Committed { database: beside, position: at }) =>
                <(Option<[u8; 16]>, u64)>::ends((database, position), (beside, at), x, y),
            _ => { assert(Seq::<u8>::empty() + x =~= x && Seq::<u8>::empty() + y =~= y); }
        }
    }
}

impl Coded for TextCorpusMode {
    open spec fn code(self) -> Seq<u8> { (self is PublishedEpoch).code() }
    open spec fn same(self, other: Self) -> bool { self == other }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) { bool::ends(a is PublishedEpoch, b is PublishedEpoch, x, y); }
}

pub open spec fn counter_parts(of: ExactVectorCounter) -> (u64, (u64, Option<F64>)) { (of.examined, (of.beyond, of.within)) }

impl Coded for ExactVectorCounter {
    open spec fn code(self) -> Seq<u8> { counter_parts(self).code() }
    open spec fn same(self, other: Self) -> bool { counter_parts(self).same(counter_parts(other)) }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        <(u64, (u64, Option<F64>))>::ends(counter_parts(a), counter_parts(b), x, y);
    }
}

pub open spec fn statistics_parts(of: TextStatistics) -> (i128, (i128, Vec<i128>)) { (of.documents, (of.length, of.frequencies)) }

impl Coded for TextStatistics {
    open spec fn code(self) -> Seq<u8> { statistics_parts(self).code() }
    open spec fn same(self, other: Self) -> bool { statistics_parts(self).same(statistics_parts(other)) }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        <(i128, (i128, Vec<i128>))>::ends(statistics_parts(a), statistics_parts(b), x, y);
    }
}

pub open spec fn entry_parts<R>(of: RankedEntry<R>) -> (R, AdapterOrigin) { (of.row, of.origin) }

impl<R: Coded> Coded for RankedEntry<R> {
    open spec fn code(self) -> Seq<u8> { entry_parts(self).code() }
    open spec fn same(self, other: Self) -> bool { entry_parts(self).same(entry_parts(other)) }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        <(R, AdapterOrigin)>::ends(entry_parts(a), entry_parts(b), x, y);
    }
}

pub type Name = (leaf::Text, leaf::Text);
pub type Place = (Vec<u8>, Vec<u8>);

pub open spec fn fused_parts<R>(of: FusedTopEntry<R>) -> (Name, (Place, (F64, (Vec<Option<u32>>, R)))) {
    ((of.table.schema, of.table.name), ((of.place, of.id), (of.score, (of.ranks, of.row))))
}

impl<R: Coded> Coded for FusedTopEntry<R> {
    open spec fn code(self) -> Seq<u8> { fused_parts(self).code() }
    open spec fn same(self, other: Self) -> bool { fused_parts(self).same(fused_parts(other)) }
    proof fn ends(a: Self, b: Self, x: Seq<u8>, y: Seq<u8>) {
        <(Name, (Place, (F64, (Vec<Option<u32>>, R))))>::ends(fused_parts(a), fused_parts(b), x, y);
    }
}

pub open spec fn kind<R>(of: RankedSnapshot<R>) -> u8 {
    match of {
        RankedSnapshot::Spatial { .. } => 1,
        RankedSnapshot::Vector { .. } => 2,
        RankedSnapshot::Text { .. } => 3,
        RankedSnapshot::Fused { .. } => 4,
        RankedSnapshot::JoinedLeft { .. } => 5,
        RankedSnapshot::Joined { .. } => 6,
    }
}

/// What a snapshot holds after its kind.
pub open spec fn body<R: Coded>(of: RankedSnapshot<R>) -> Seq<u8>
    decreases of, 0nat,
{
    match of {
        RankedSnapshot::Spatial { entries, truncated } => (entries, truncated).code(),
        RankedSnapshot::Vector { entries, truncated, served } => (entries, (truncated, served)).code(),
        RankedSnapshot::Text { entries, truncated, mode, statistics } => (entries, (truncated, (mode, statistics))).code(),
        RankedSnapshot::Fused { entries, pre_require_all_truncated, leg_truncated, leg_served } =>
            (entries, (pre_require_all_truncated, (leg_truncated, leg_served))).code(),
        RankedSnapshot::JoinedLeft { left, left_complete } => answer_bytes(*left) + left_complete.code(),
        RankedSnapshot::Joined { left, pairs, omitted, has_more, left_complete } =>
            answer_bytes(*left) + (pairs, (omitted, (has_more, left_complete))).code(),
    }
}

/// The bytes of a snapshot.
pub open spec fn answer_bytes<R: Coded>(of: RankedSnapshot<R>) -> Seq<u8>
    decreases of, 1nat,
{
    seq![kind(of)] + body(of)
}

/// The two snapshots show the same: every field of one is that field of the other.
pub open spec fn same_answer<R: Coded>(a: RankedSnapshot<R>, b: RankedSnapshot<R>) -> bool
    decreases a,
{
    match (a, b) {
        (RankedSnapshot::Spatial { entries, truncated }, RankedSnapshot::Spatial { entries: e, truncated: t }) =>
            entries.same(e) && truncated == t,
        (RankedSnapshot::Vector { entries, truncated, served }, RankedSnapshot::Vector { entries: e, truncated: t, served: s }) =>
            entries.same(e) && truncated == t && served.same(s),
        (
            RankedSnapshot::Text { entries, truncated, mode, statistics },
            RankedSnapshot::Text { entries: e, truncated: t, mode: m, statistics: s },
        ) => entries.same(e) && truncated == t && mode == m && statistics.same(s),
        (
            RankedSnapshot::Fused { entries, pre_require_all_truncated, leg_truncated, leg_served },
            RankedSnapshot::Fused { entries: e, pre_require_all_truncated: p, leg_truncated: t, leg_served: s },
        ) => entries.same(e) && pre_require_all_truncated == p && leg_truncated.same(t) && leg_served.same(s),
        (RankedSnapshot::JoinedLeft { left, left_complete }, RankedSnapshot::JoinedLeft { left: l, left_complete: c }) =>
            same_answer(*left, *l) && left_complete == c,
        (
            RankedSnapshot::Joined { left, pairs, omitted, has_more, left_complete },
            RankedSnapshot::Joined { left: l, pairs: p, omitted: o, has_more: m, left_complete: c },
        ) => same_answer(*left, *l) && pairs.same(p) && omitted == o && has_more == m && left_complete == c,
        _ => false,
    }
}

type Scored<R> = Vec<(RankedEntry<R>, F64)>;
type Pairs<R> = Vec<(usize, Option<RankedEntry<R>>)>;

proof fn spatial_ends<R: Coded>(a: RankedSnapshot<R>, b: RankedSnapshot<R>, x: Seq<u8>, y: Seq<u8>)
    requires kind(a) == 1, kind(b) == kind(a), body(a) + x == body(b) + y,
    ensures same_answer(a, b), x == y,
{
    match (a, b) {
        (
            RankedSnapshot::Spatial { entries, truncated },
            RankedSnapshot::Spatial { entries: e, truncated: t },
        ) => {
            <(Scored<R>, bool)>::ends((entries, truncated), (e, t), x, y);
        }
        _ => {}
    }
}

proof fn vector_ends<R: Coded>(a: RankedSnapshot<R>, b: RankedSnapshot<R>, x: Seq<u8>, y: Seq<u8>)
    requires kind(a) == 2, kind(b) == kind(a), body(a) + x == body(b) + y,
    ensures same_answer(a, b), x == y,
{
    match (a, b) {
        (
            RankedSnapshot::Vector { entries, truncated, served },
            RankedSnapshot::Vector { entries: e, truncated: t, served: s },
        ) => {
            <(Scored<R>, (bool, ExactVectorCounter))>::ends((entries, (truncated, served)), (e, (t, s)), x, y);
        }
        _ => {}
    }
}

proof fn text_ends<R: Coded>(a: RankedSnapshot<R>, b: RankedSnapshot<R>, x: Seq<u8>, y: Seq<u8>)
    requires kind(a) == 3, kind(b) == kind(a), body(a) + x == body(b) + y,
    ensures same_answer(a, b), x == y,
{
    match (a, b) {
        (
            RankedSnapshot::Text { entries, truncated, mode, statistics },
            RankedSnapshot::Text { entries: e, truncated: t, mode: m, statistics: s },
        ) => {
            <(Scored<R>, (bool, (TextCorpusMode, Option<TextStatistics>)))>::ends(
                (entries, (truncated, (mode, statistics))), (e, (t, (m, s))), x, y,
            );
        }
        _ => {}
    }
}

proof fn fused_ends<R: Coded>(a: RankedSnapshot<R>, b: RankedSnapshot<R>, x: Seq<u8>, y: Seq<u8>)
    requires kind(a) == 4, kind(b) == kind(a), body(a) + x == body(b) + y,
    ensures same_answer(a, b), x == y,
{
    match (a, b) {
        (
            RankedSnapshot::Fused { entries, pre_require_all_truncated, leg_truncated, leg_served },
            RankedSnapshot::Fused { entries: e, pre_require_all_truncated: p, leg_truncated: t, leg_served: s },
        ) => {
            <(Vec<FusedTopEntry<RankedEntry<R>>>, (bool, (Vec<bool>, Vec<Option<ExactVectorCounter>>)))>::ends(
                (entries, (pre_require_all_truncated, (leg_truncated, leg_served))), (e, (p, (t, s))), x, y,
            );
        }
        _ => {}
    }
}

proof fn an_answer_ends<R: Coded>(a: RankedSnapshot<R>, b: RankedSnapshot<R>, x: Seq<u8>, y: Seq<u8>)
    requires answer_bytes(a) + x == answer_bytes(b) + y,
    ensures same_answer(a, b), x == y,
    decreases a, 1nat,
{
    a_tag_ends(kind(a), kind(b), body(a), body(b), x, y);
    if kind(a) == 1 {
        spatial_ends(a, b, x, y);
    } else if kind(a) == 2 {
        vector_ends(a, b, x, y);
    } else if kind(a) == 3 {
        text_ends(a, b, x, y);
    } else if kind(a) == 4 {
        fused_ends(a, b, x, y);
    } else {
        joined_ends(a, b, x, y);
    }
}

proof fn grouped(first: Seq<u8>, second: Seq<u8>, rest: Seq<u8>)
    ensures (first + second) + rest == first + (second + rest),
{
    assert((first + second) + rest =~= first + (second + rest));
}

/// A joined snapshot is its left snapshot and then the parts of its own.
proof fn left_comes_first<R: Coded>(of: RankedSnapshot<R>, x: Seq<u8>)
    ensures
        match of {
            RankedSnapshot::JoinedLeft { left, left_complete } => body(of) + x == answer_bytes(*left) + (left_complete.code() + x),
            RankedSnapshot::Joined { left, pairs, omitted, has_more, left_complete } =>
                body(of) + x == answer_bytes(*left) + ((pairs, (omitted, (has_more, left_complete))).code() + x),
            _ => true,
        },
{
    match of {
        RankedSnapshot::JoinedLeft { left, left_complete } => grouped(answer_bytes(*left), left_complete.code(), x),
        RankedSnapshot::Joined { left, pairs, omitted, has_more, left_complete } =>
            grouped(answer_bytes(*left), (pairs, (omitted, (has_more, left_complete))).code(), x),
        _ => {}
    }
}

proof fn joined_ends<R: Coded>(a: RankedSnapshot<R>, b: RankedSnapshot<R>, x: Seq<u8>, y: Seq<u8>)
    requires kind(a) == 5 || kind(a) == 6, kind(b) == kind(a), body(a) + x == body(b) + y,
    ensures same_answer(a, b), x == y,
    decreases a, 0nat,
{
    // The bytes of the left snapshot stand here as one part. What they are made of is the claim of `an_answer_ends`.
    hide(answer_bytes);
    left_comes_first(a, x);
    left_comes_first(b, y);
    match (a, b) {
        (RankedSnapshot::JoinedLeft { left, left_complete }, RankedSnapshot::JoinedLeft { left: l, left_complete: c }) => {
            an_answer_ends(*left, *l, left_complete.code() + x, c.code() + y);
            bool::ends(left_complete, c, x, y);
        }
        (
            RankedSnapshot::Joined { left, pairs, omitted, has_more, left_complete },
            RankedSnapshot::Joined { left: l, pairs: p, omitted: o, has_more: m, left_complete: c },
        ) => {
            let (rest, other) = ((pairs, (omitted, (has_more, left_complete))), (p, (o, (m, c))));
            an_answer_ends(*left, *l, rest.code() + x, other.code() + y);
            <(Pairs<R>, (u64, (bool, bool)))>::ends(rest, other, x, y);
        }
        _ => {}
    }
}

/// Two snapshots of equal bytes show the same.
pub proof fn equal_bytes_show_equal_answers<R: Coded>(a: RankedSnapshot<R>, b: RankedSnapshot<R>)
    requires answer_bytes(a) == answer_bytes(b),
    ensures same_answer(a, b),
{
    let none = Seq::<u8>::empty();
    assert(answer_bytes(a) + none =~= answer_bytes(b) + none);
    an_answer_ends(a, b, none, none);
}

}

/// A value that the digest reads.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Part: Coded {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + self.code()))]
    fn put(&self, to: &mut Framing);
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Part for bool {
    fn put(&self, to: &mut Framing) { to.tag(layout_step::bool_tag(*self)); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Part for u8 {
    fn put(&self, to: &mut Framing) { to.tag(*self); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Part for u32 {
    fn put(&self, to: &mut Framing) { to.half(*self); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Part for u64 {
    fn put(&self, to: &mut Framing) { to.word(*self); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Part for usize {
    fn put(&self, to: &mut Framing) { to.word(layout_step::ordinal_word(*self)); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Part for i128 {
    fn put(&self, to: &mut Framing) {
        to.word(layout_step::high_word(*self));
        to.word(layout_step::low_word(*self));
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(to@ =~= old(to)@ + self.code()); }
    }
}

/// Typed scores identify all NaNs and keep the two signed zeros distinct.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == float_bits::canonical_of(value.0)))]
fn score_word(value: &F64) -> u64 { float_bits::canonical(leaf::bits(value)) }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Part for F64 {
    fn put(&self, to: &mut Framing) { to.word(score_word(self)); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Part for leaf::Text {
    fn put(&self, to: &mut Framing) { to.bytes(leaf::text(self)); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<const N: usize> Part for [u8; N] {
    fn put(&self, to: &mut Framing) { to.fixed(self); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<T: Part> Part for Option<T> {
    fn put(&self, to: &mut Framing) {
        match self {
            None => to.tag(layout_step::option_tag(false)),
            Some(held) => {
                to.tag(layout_step::option_tag(true));
                held.put(to);
            }
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(to@ =~= old(to)@ + self.code()); }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<A: Part, B: Part> Part for (A, B) {
    fn put(&self, to: &mut Framing) {
        self.0.put(to);
        self.1.put(to);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(to@ =~= old(to)@ + self.code()); }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<T: Part> Part for Vec<T> {
    fn put(&self, to: &mut Framing) {
        to.count(self.len());
        let mut i = 0usize;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(to@ =~= old(to)@ + count_layout(self@.len()) + joined_layout(each(self@, one::<T>(), 0))); }
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
            invariant
                i <= self@.len(),
                to@ == old(to)@ + count_layout(self@.len()) + joined_layout(each(self@, one::<T>(), i as nat)),
            decreases self@.len() - i,
        ))]
        while layout_step::has_item(i, self.len()) {
            self[i].put(to);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                each_push(self@, one::<T>(), i as nat);
                assert(to@ =~= old(to)@ + count_layout(self@.len()) + joined_layout(each(self@, one::<T>(), i as nat + 1)));
            }
            i = layout_step::after_item(i);
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(to@ =~= old(to)@ + self.code()); }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + origin.code()))]
fn put_origin(to: &mut Framing, origin: &AdapterOrigin) {
    match origin {
        AdapterOrigin::Committed { database, position } => {
            to.tag(layout_step::origin_tag(true));
            database.put(to);
            position.put(to);
        }
        AdapterOrigin::Staged => to.tag(layout_step::origin_tag(false)),
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + origin.code()); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + mode.code()))]
fn put_mode(to: &mut Framing, mode: &TextCorpusMode) {
    to.tag(layout_step::mode_tag(match mode { TextCorpusMode::Exact => false, TextCorpusMode::PublishedEpoch => true }));
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Part for ExactVectorCounter {
    fn put(&self, to: &mut Framing) {
        let ExactVectorCounter { examined, beyond, within } = self;
        examined.put(to);
        beyond.put(to);
        within.put(to);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(to@ =~= old(to)@ + self.code()); }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Part for TextStatistics {
    fn put(&self, to: &mut Framing) {
        let TextStatistics { documents, length, frequencies } = self;
        documents.put(to);
        length.put(to);
        frequencies.put(to);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(to@ =~= old(to)@ + self.code()); }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<R: Part> Part for RankedEntry<R> {
    fn put(&self, to: &mut Framing) {
        let RankedEntry { row, origin } = self;
        row.put(to);
        put_origin(to, origin);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(to@ =~= old(to)@ + self.code()); }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<R: Part> Part for FusedTopEntry<R> {
    fn put(&self, to: &mut Framing) {
        let FusedTopEntry { table: TableName { schema, name }, place, id, score, ranks, row } = self;
        schema.put(to);
        name.put(to);
        place.put(to);
        id.put(to);
        score.put(to);
        ranks.put(to);
        row.put(to);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(to@ =~= old(to)@ + self.code()); }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + (*entries, (*truncated, (*mode, *statistics))).code()))]
fn put_text<R: Part>(
    to: &mut Framing, entries: &Vec<(RankedEntry<R>, F64)>, truncated: &bool, mode: &TextCorpusMode, statistics: &Option<TextStatistics>,
) {
    entries.put(to);
    truncated.put(to);
    put_mode(to, mode);
    statistics.put(to);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + (*entries, (*truncated, (*mode, *statistics))).code()); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + (*entries, (*truncated, (*legs, *served))).code()))]
fn put_fused<R: Part>(
    to: &mut Framing, entries: &Vec<FusedTopEntry<RankedEntry<R>>>, truncated: &bool, legs: &Vec<bool>, served: &Vec<Option<ExactVectorCounter>>,
) {
    entries.put(to);
    truncated.put(to);
    legs.put(to);
    served.put(to);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + (*entries, (*truncated, (*legs, *served))).code()); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + (*entries, (*truncated, *served)).code()))]
fn put_vector<R: Part>(
    to: &mut Framing, entries: &Vec<(RankedEntry<R>, F64)>, truncated: &bool, served: &ExactVectorCounter,
) {
    entries.put(to);
    truncated.put(to);
    served.put(to);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + (*entries, (*truncated, *served)).code()); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + (*entries, *truncated).code()))]
fn put_spatial<R: Part>(
    to: &mut Framing, entries: &Vec<(RankedEntry<R>, F64)>, truncated: &bool,
) {
    entries.put(to);
    truncated.put(to);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + (*entries, *truncated).code()); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + (*pairs, (*omitted, (*has_more, *left_complete))).code()))]
fn put_pairs<R: Part>(
    to: &mut Framing, pairs: &Vec<(usize, Option<RankedEntry<R>>)>, omitted: &u64, has_more: &bool, left_complete: &bool,
) {
    pairs.put(to);
    omitted.put(to);
    has_more.put(to);
    left_complete.put(to);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + (*pairs, (*omitted, (*has_more, *left_complete))).code()); }
}

/// Writes every field of the snapshot.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    ensures final(to)@ == old(to)@ + answer_bytes(*answer),
    decreases *answer,
))]
fn put_answer<R: Part>(to: &mut Framing, answer: &RankedSnapshot<R>) {
    match answer {
        RankedSnapshot::Spatial { entries, truncated } => {
            to.tag(layout_step::snapshot_tag(Shape::Spatial));
            put_spatial(to, entries, truncated);
        }
        RankedSnapshot::Vector { entries, truncated, served } => {
            to.tag(layout_step::snapshot_tag(Shape::Vector));
            put_vector(to, entries, truncated, served);
        }
        RankedSnapshot::Text { entries, truncated, mode, statistics } => {
            to.tag(layout_step::snapshot_tag(Shape::Text));
            put_text(to, entries, truncated, mode, statistics);
        }
        RankedSnapshot::Fused { entries, pre_require_all_truncated, leg_truncated, leg_served } => {
            to.tag(layout_step::snapshot_tag(Shape::Fused));
            put_fused(to, entries, pre_require_all_truncated, leg_truncated, leg_served);
        }
        RankedSnapshot::JoinedLeft { left, left_complete } => {
            to.tag(layout_step::snapshot_tag(Shape::JoinedLeft));
            put_answer(to, left);
            left_complete.put(to);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(to@ =~= (old(to)@ + seq![5u8]) + (answer_bytes(**left) + left_complete.code())); }
        }
        RankedSnapshot::Joined { left, pairs, omitted, has_more, left_complete } => {
            to.tag(layout_step::snapshot_tag(Shape::Joined));
            put_answer(to, left);
            put_pairs(to, pairs, omitted, has_more, left_complete);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let tail = (*pairs, (*omitted, (*has_more, *left_complete))).code();
                assert(to@ =~= (old(to)@ + seq![6u8]) + (answer_bytes(**left) + tail));
            }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(to@ == (old(to)@ + seq![kind(*answer)]) + body(*answer));
        a_tag_leads(old(to)@, kind(*answer), body(*answer));
    }
}

/// The digest of a snapshot, under the domain of its hash.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == sha256(domain@ + answer_bytes(*answer))))]
pub(crate) fn digest<R: Part>(domain: &[u8], answer: &RankedSnapshot<R>) -> Digest {
    let mut to = Framing::new(domain);
    put_answer(&mut to, answer);
    Hashing::new(to.into_bytes().as_slice()).finish()
}

#[cfg(test)]
mod tests {
    use super::{AdapterOrigin, F64, RankedEntry, RankedSnapshot, TextCorpusMode, digest};

    #[test]
    fn text_digest_distinguishes_provenance_and_corpus_mode_without_statistics() {
        let shown = |origin, mode| {
            let entry = RankedEntry { row: 1u64, origin };
            digest(b"text", &RankedSnapshot::Text {
                entries: vec![(entry, F64(1.0))], truncated: false, mode, statistics: None,
            })
        };
        let local = AdapterOrigin::Committed { database: None, position: 7 };
        let exact = shown(local, TextCorpusMode::Exact);
        assert_ne!(exact, shown(local, TextCorpusMode::PublishedEpoch));
        assert_ne!(exact, shown(AdapterOrigin::Staged, TextCorpusMode::Exact));
        assert_ne!(exact, shown(AdapterOrigin::Committed { database: None, position: 8 }, TextCorpusMode::Exact));
        assert_ne!(exact, shown(AdapterOrigin::Committed { database: Some([0; 16]), position: 7 }, TextCorpusMode::Exact));
    }

    #[test]
    fn score_digest_unifies_nan_payloads_but_distinguishes_signed_zero() {
        let scored = |score| {
            let entry = RankedEntry { row: 1u64, origin: AdapterOrigin::Staged };
            digest(b"score", &RankedSnapshot::Spatial { entries: vec![(entry, F64(score))], truncated: false })
        };
        assert_eq!(scored(f64::from_bits(0xfff0_0000_0000_0001)), scored(f64::NAN));
        assert_ne!(scored(f64::INFINITY), scored(f64::NAN));
        assert_ne!(scored(-0.0), scored(0.0));
    }
}
