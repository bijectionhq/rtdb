//! What a read asks of the pages of a table, before the salt of any directory: the valid time, the labels it may see, and
//! the units whose rows are gone.
//!
//! One question often stands for several reads ([`ZoneMapQuery::union`]), and for the search of newer versions that cover
//! an older one ([`ZoneMapQuery::for_history_resolution`]). A question that keeps less than the reads need hides rows
//! silently, so each of these is stated over the rows that a question [`keeps`].
//! `verification/verus/zone_question` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::lex_native::compare;

use crate::{label_slots::Stems, page_facts::FLAG_PLACE_LABELS};
use rtdb_storage_encoding::tag_marks::Tag;
#[cfg(verus_keep_ghost)]
use {
    crate::{label_slots::holds, zone_skip::{Row, overlaps}},
    vstd::prelude::*,
};

/// Half-open valid-time query window `[from, to)` in microseconds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ValidTimeRange {
    pub from: i64,
    pub to: i64,
}

/// Which label namespace a [`ZoneMapQuery`]'s scope labels belong to.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScopeDomain {
    /// Matches any page summary regardless of `FLAG_PLACE_LABELS` (used by direct callers & time-series blocks).
    Any,
    /// Matches only summaries built over `_key_prefix` (`FLAG_PLACE_LABELS` set); others conservatively match.
    Place,
}

/// Salt-independent zone-map pruning query constructed from a read's place or label scope,
/// bitemporal valid-time window, and active closed erasure units.
///
/// Materialized once per persisted directory against that directory's per-run `zone_map_salt`
/// via [`ZoneMapQuery::compile`], so one query safely prunes across multiple independently salted runs.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ZoneMapQuery {
    /// Optional scope labels (`None` = unrestricted).
    pub labels: Option<(ScopeDomain, Vec<Vec<u8>>)>,
    /// Optional half-open valid-time query window `[from, to)`.
    pub valid_range: Option<ValidTimeRange>,
    /// Optional erasure epoch (`all_erased_before_epoch <= epoch`).
    pub erasure_epoch: Option<u64>,
    /// Closed erasure-unit 32-byte digests.
    pub closed_unit_digests: Vec<[u8; 32]>,
    /// Whether closed-unit pruning is enabled for this phase (safe for nomination/direct scans;
    /// cleared by [`Self::for_history_resolution`] so redacted newer versions still cover older versions).
    pub prune_closed_units: bool,
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the unrestricted query.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ZoneMapQuery {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.labels.is_none(), out.valid_range.is_none(), out.erasure_epoch.is_none(),
        out.closed_unit_digests@.len() == 0, !out.prune_closed_units,
        forall|row: PlainRow, places: bool| #[trigger] keeps(out, places, row),
    ))]
    fn default() -> Self {
        Self {
            labels: None,
            valid_range: None,
            erasure_epoch: None,
            closed_unit_digests: Vec::new(),
            prune_closed_units: false,
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// A row with its own label. Its units are known by their digests.
pub type PlainRow = Row<Seq<u8>, Seq<u8>>;

pub open spec fn lists(list: Seq<Vec<u8>>, label: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < list.len() && (#[trigger] list[i])@ == label
}

/// Whether labels of `domain` say anything of a page whose labels are the rows' places, or are not.
pub open spec fn speaks_of(domain: ScopeDomain, places: bool) -> bool {
    match domain {
        ScopeDomain::Any => true,
        ScopeDomain::Place => places,
    }
}

/// Whether the reads behind `query` may need `row`. `places` tells that the label of a row is its place. A row without a
/// label is seen by every read.
pub open spec fn keeps(query: ZoneMapQuery, places: bool, row: PlainRow) -> bool {
    &&& match query.valid_range { Some(range) => overlaps((range.from, range.to), row.from, row.to), None => true }
    &&& match (query.erasure_epoch, row.erased_at) { (Some(epoch), Some(at)) => at > epoch, _ => true }
    &&& query.prune_closed_units ==> forall|unit: Seq<u8>| #[trigger] row.units.contains(unit)
            ==> !holds(query.closed_unit_digests@, unit)
    &&& match (query.labels, row.label) {
        (Some((domain, labels)), Some(label)) => speaks_of(domain, places) ==> lists(labels@, label),
        _ => true,
    }
}

proof fn one_more_label(list: Seq<Vec<u8>>, next: Vec<u8>)
    ensures forall|label: Seq<u8>| #[trigger] lists(list.push(next), label) == (lists(list, label) || label == next@),
{
    let all = list.push(next);
    assert forall|label: Seq<u8>| #[trigger] lists(all, label) == (lists(list, label) || label == next@) by {
        if lists(list, label) {
            let i = choose|i: int| 0 <= i < list.len() && (#[trigger] list[i])@ == label;
            assert(all[i]@ == label);
        }
        if label == next@ { assert(all[list.len() as int]@ == label); }
        if lists(all, label) {
            let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i])@ == label;
            if i < list.len() { assert(list[i]@ == label); }
        }
    }
}

/// The same for the first labels of a list.
proof fn one_label_further(list: Seq<Vec<u8>>, at: int)
    requires 0 <= at < list.len(),
    ensures forall|label: Seq<u8>| #[trigger] lists(list.take(at + 1), label) == (lists(list.take(at), label) || label == list[at]@),
{
    one_more_label(list.take(at), list[at]);
    assert(list.take(at + 1) =~= list.take(at).push(list[at]));
}

proof fn one_more_digest(list: Seq<Tag>, next: Tag)
    ensures forall|unit: Seq<u8>| #[trigger] holds(list.push(next), unit) == (holds(list, unit) || unit == next@),
{
    let all = list.push(next);
    assert forall|unit: Seq<u8>| #[trigger] holds(all, unit) == (holds(list, unit) || unit == next@) by {
        if holds(list, unit) {
            let i = choose|i: int| 0 <= i < list.len() && (#[trigger] list[i])@ == unit;
            assert(all[i]@ == unit);
        }
        if unit == next@ { assert(all[list.len() as int]@ == unit); }
        if holds(all, unit) {
            let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i])@ == unit;
            if i < list.len() { assert(list[i]@ == unit); }
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@))]
fn copied(bytes: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(bytes.len());
    copy.extend_from_slice(bytes);
    #[cfg(verus_keep_ghost)]
    proof! { assert(copy@ =~= bytes@); }
    copy
}

/// The labels that `left` or `right` lists. Two ascending lists give one, with each label once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|label: Seq<u8>| #[trigger] lists(out@, label) == (lists(left@, label) || lists(right@, label)),
))]
fn either(left: &[Vec<u8>], right: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut out: Vec<Vec<u8>> = Vec::new();
    let mut l = 0usize;
    let mut r = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            l <= left@.len(), r <= right@.len(),
            forall|label: Seq<u8>| #[trigger] lists(out@, label)
                == (lists(left@.take(l as int), label) || lists(right@.take(r as int), label)),
        decreases left@.len() - l + right@.len() - r,
    ))]
    while l < left.len() || r < right.len() {
        let side = if r == right.len() {
            Ordering::Less
        } else if l == left.len() {
            Ordering::Greater
        } else {
            compare(left[l].as_slice(), right[r].as_slice())
        };
        let (from_left, from_right) = (!matches!(side, Ordering::Greater), !matches!(side, Ordering::Less));
        let next = if from_left { copied(left[l].as_slice()) } else { copied(right[r].as_slice()) };
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more_label(out@, next);
            if from_left { one_label_further(left@, l as int); }
            if from_right { one_label_further(right@, r as int); }
        }
        out.push(next);
        if from_left { l += 1; }
        if from_right { r += 1; }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(left@.take(l as int) =~= left@);
        assert(right@.take(r as int) =~= right@);
    }
    out
}

/// The labels of `list`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|label: Seq<u8>| #[trigger] lists(out@, label) == lists(list@, label),
))]
fn same_labels(list: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut out: Vec<Vec<u8>> = Vec::with_capacity(list.len());
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= list@.len(),
            forall|label: Seq<u8>| #[trigger] lists(out@, label) == lists(list@.take(at as int), label),
        decreases list@.len() - at,
    ))]
    while at < list.len() {
        let next = copied(list[at].as_slice());
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more_label(out@, next);
            one_label_further(list@, at as int);
        }
        out.push(next);
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(list@.take(at as int) =~= list@); }
    out
}

/// The digests that are on both sides, as `mine` has them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|unit: Seq<u8>| #[trigger] holds(out@, unit) == (holds(mine@, unit) && holds(other@, unit)),
))]
fn on_both(mine: &[Tag], other: &[Tag]) -> Vec<Tag> {
    let theirs = Stems::of(other);
    let mut out: Vec<Tag> = Vec::new();
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= mine@.len(), theirs.well(),
            forall|unit: Seq<u8>| #[trigger] holds(theirs.list(), unit) == holds(other@, unit),
            forall|unit: Seq<u8>| #[trigger] holds(out@, unit) == (holds(mine@.take(at as int), unit) && holds(other@, unit)),
        decreases mine@.len() - at,
    ))]
    while at < mine.len() {
        let found = theirs.find(&mine[at]).is_some();
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = mine@[at as int];
            assert(found == holds(theirs.list(), next@));
            one_more_digest(out@, next);
            one_more_digest(mine@.take(at as int), next);
            assert(mine@.take(at + 1) =~= mine@.take(at as int).push(next));
        }
        if found { out.push(mine[at]); }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(mine@.take(at as int) =~= mine@); }
    out
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ValidTimeRange {
    /// Constructs a half-open range `[from, to)`. Returns `None` when `from >= to`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out { Some(range) => from < to && range.from == from && range.to == to, None => from >= to },
    ))]
    pub fn half_open(from: i64, to: i64) -> Option<Self> {
        if from < to { Some(Self { from, to }) } else { None }
    }

    /// The least range around two.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|from: int, to: int| overlaps((self.from, self.to), from, to) || overlaps((other.from, other.to), from, to)
            ==> #[trigger] overlaps((out.from, out.to), from, to),
    ))]
    fn around(self, other: Self) -> Self {
        Self {
            from: if self.from <= other.from { self.from } else { other.from },
            to: if self.to >= other.to { self.to } else { other.to },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ScopeDomain {
    /// Whether these labels say anything of a page with these flags.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == speaks_of(self, flags & 64u8 != 0)))]
    pub fn matches_flags(self, flags: u8) -> bool {
        match self {
            Self::Any => true,
            Self::Place => (flags & FLAG_PLACE_LABELS) != 0,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self == other)))]
    fn same(self, other: Self) -> bool {
        match self {
            Self::Any => matches!(other, Self::Any),
            Self::Place => matches!(other, Self::Place),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ZoneMapQuery {
    /// Whether no page can be passed over for this question, so nobody needs to ask it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out ==> forall|row: PlainRow, places: bool| #[trigger] keeps(*self, places, row),
    ))]
    pub fn is_unrestricted(&self) -> bool {
        self.labels.is_none()
            && self.valid_range.is_none()
            && self.erasure_epoch.is_none()
            && (!self.prune_closed_units || self.closed_unit_digests.is_empty())
    }

    /// Derives the sound pruning query for history-coverage resolution (Pass 2):
    /// - Retains `ScopeDomain::Place` (an entity's `_key_prefix` is immutable across all its versions).
    /// - Drops `valid_range`: a newer version outside the range covers no instant of it, but still ends or starts the
    ///   slice an older version shows there, and that slice is answered with its whole extent.
    /// - Drops `closed_unit_digests` and `erasure_epoch` so newer higher-label, unit-redacted or
    ///   erased puts still cover older puts.
    ///
    /// So it keeps every version of an entity of which this question keeps one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|kept: PlainRow, other: PlainRow, places: bool|
            #[trigger] keeps(*self, places, kept) && (places ==> other.label == kept.label)
            ==> #[trigger] keeps(out, places, other),
    ))]
    pub fn for_history_resolution(&self) -> Self {
        let labels = match &self.labels {
            Some((ScopeDomain::Place, places)) => Some((ScopeDomain::Place, same_labels(places.as_slice()))),
            _ => None,
        };
        Self { labels, valid_range: None, erasure_epoch: None, closed_unit_digests: Vec::new(), prune_closed_units: false }
    }

    /// Conservative union of two queries targeting the same table (zero false negatives for both).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|row: PlainRow, places: bool| keeps(*self, places, row) || keeps(*other, places, row)
            ==> #[trigger] keeps(out, places, row),
    ))]
    pub fn union(&self, other: &Self) -> Self {
        let labels = match (&self.labels, &other.labels) {
            (Some((domain, mine)), Some((another, theirs))) => {
                if domain.same(*another) { Some((*domain, either(mine.as_slice(), theirs.as_slice()))) } else { None }
            }
            _ => None,
        };
        let valid_range = match (self.valid_range, other.valid_range) {
            (Some(mine), Some(theirs)) => Some(mine.around(theirs)),
            _ => None,
        };
        let erasure_epoch = match (self.erasure_epoch, other.erasure_epoch) {
            (Some(mine), Some(theirs)) => Some(if mine <= theirs { mine } else { theirs }),
            _ => None,
        };
        let closed_unit_digests = if self.prune_closed_units && other.prune_closed_units {
            on_both(self.closed_unit_digests.as_slice(), other.closed_unit_digests.as_slice())
        } else {
            Vec::new()
        };
        let prune_closed_units = !closed_unit_digests.is_empty();
        Self { labels, valid_range, erasure_epoch, closed_unit_digests, prune_closed_units }
    }
}
