//! A database is identified by its id and birth key. A feed must fit range by range.
#![allow(clippy::indexing_slicing, reason = "The search invariants bound each index.")]

use std::cmp::Ordering;
use crate::access_step::Reach;
use rtdb_scalar::lex_native::compare;
use rtdb_storage_encoding::key_range::{KeyRange, MAX_KEY_RANGE_BYTES};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_COVERAGE_RANGES: usize = 16;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const NIL_ID: [u8; 16] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields))]
pub enum Coverage {
    /// Every database of the cell, in whichever of its pools serves it, and every pool-wide target.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone"))]
    Cell,
    KeyRanges { ranges: Vec<KeyRange> },
    Database { id: [u8; 16], birth_key: Vec<u8> },
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccessTarget<'a> {
    /// A pool-wide act at the pool that serves it.
    Pool,
    /// A cell-wide read any pool of the cell serves: the cell's route register and its journal, which name every
    /// database of the cell. Only whole-cell coverage admits it.
    Cell,
    Feed(&'a [KeyRange]),
    Database { id: [u8; 16], birth_key: &'a [u8] },
    /// One database's changes delivered by a pool feed: covered as the database is, admitted to feed rights.
    FeedOf { id: [u8; 16], birth_key: &'a [u8] },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AccessTarget<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> self is Feed || self is FeedOf,
    ))]
    pub(crate) fn is_feed(self) -> bool {
        match self {
            Self::Feed(_) | Self::FeedOf { .. } => true,
            Self::Pool | Self::Cell | Self::Database { .. } => false,
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn spans_one(ranges: Seq<KeyRange>, asked: KeyRange) -> bool {
        exists|i: int| 0 <= i < ranges.len() && #[trigger] ranges[i].spans(asked)
    }

    pub open spec fn spans_feed(ranges: Seq<KeyRange>, asked: Seq<KeyRange>) -> bool {
        forall|i: int| 0 <= i < asked.len() ==> #[trigger] spans_one(ranges, asked[i])
    }

    pub open spec fn holds_birth(ranges: Seq<KeyRange>, key: Seq<u8>) -> bool {
        exists|i: int| 0 <= i < ranges.len() && #[trigger] ranges[i].holds(key)
    }

    impl Coverage {
        pub open spec fn includes(self, target: AccessTarget<'_>) -> bool {
            match self {
                Self::Cell => true,
                Self::KeyRanges { ranges } => match target {
                    AccessTarget::Pool | AccessTarget::Cell => false,
                    AccessTarget::Feed(asked) => spans_feed(ranges@, asked@),
                    AccessTarget::Database { birth_key, .. } | AccessTarget::FeedOf { birth_key, .. } =>
                        holds_birth(ranges@, birth_key@),
                },
                Self::Database { id, birth_key } => match target {
                    AccessTarget::Pool | AccessTarget::Cell | AccessTarget::Feed(_) => false,
                    AccessTarget::Database { id: asked, birth_key: key } | AccessTarget::FeedOf { id: asked, birth_key: key } =>
                        id@ == asked@ && birth_key@ == key@,
                },
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == spans_one(ranges@, *asked)))]
fn covers_range(ranges: &[KeyRange], asked: &KeyRange) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= ranges@.len(),
            forall|j: int| 0 <= j < i ==> !#[trigger] ranges@[j].spans(*asked),
        decreases ranges@.len() - i,
    ))]
    while i < ranges.len() {
        if ranges[i].covers(asked) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(ranges@[i as int].spans(*asked)); }
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == spans_feed(ranges@, asked@)))]
fn covers_feed(ranges: &[KeyRange], asked: &[KeyRange]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= asked@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] spans_one(ranges@, asked@[j]),
        decreases asked@.len() - i,
    ))]
    while i < asked.len() {
        if !covers_range(ranges, &asked[i]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!spans_one(ranges@, asked@[i as int])); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds_birth(ranges@, key@)))]
fn covers_birth(ranges: &[KeyRange], key: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= ranges@.len(),
            forall|j: int| 0 <= j < i ==> !#[trigger] ranges@[j].holds(key@),
        decreases ranges@.len() - i,
    ))]
    while i < ranges.len() {
        if ranges[i].contains(key) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(ranges@[i as int].holds(key@)); }
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Coverage {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Cell <==> (*self) is Cell,
        out is Range <==> (*self) is KeyRanges,
        out is Database <==> (*self) is Database,
    ))]
    pub(crate) fn reach(&self) -> Reach {
        match self {
            Self::Cell => Reach::Cell,
            Self::KeyRanges { .. } => Reach::Range,
            Self::Database { .. } => Reach::Database,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match *self {
        Self::Cell => true,
        Self::KeyRanges { ranges } => 0 < ranges@.len() <= MAX_COVERAGE_RANGES,
        Self::Database { id, birth_key } => id@ != NIL_ID@ && 0 < birth_key@.len() <= MAX_KEY_RANGE_BYTES,
    }))]
    pub fn valid(&self) -> bool {
        match self {
            Self::Cell => true,
            Self::KeyRanges { ranges } => !ranges.is_empty() && ranges.len() <= MAX_COVERAGE_RANGES,
            Self::Database { id, birth_key } => !matches!(compare(id, &NIL_ID), Ordering::Equal)
                && !birth_key.is_empty() && birth_key.len() <= MAX_KEY_RANGE_BYTES,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.includes(target)))]
    pub fn admits(&self, target: AccessTarget<'_>) -> bool {
        match (self, target) {
            (Self::Cell, _) => true,
            (Self::KeyRanges { ranges }, AccessTarget::Feed(asked)) => covers_feed(ranges.as_slice(), asked),
            (Self::KeyRanges { ranges }, AccessTarget::Database { birth_key, .. } | AccessTarget::FeedOf { birth_key, .. }) =>
                covers_birth(ranges.as_slice(), birth_key),
            (Self::Database { id, birth_key }, AccessTarget::Database { id: asked, birth_key: key }
                | AccessTarget::FeedOf { id: asked, birth_key: key }) =>
                matches!(compare(id, &asked), Ordering::Equal) && matches!(compare(birth_key.as_slice(), key), Ordering::Equal),
            (Self::Database { .. }, AccessTarget::Feed(_)) => false,
            (Self::Database { .. } | Self::KeyRanges { .. }, AccessTarget::Pool | AccessTarget::Cell) => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match *self {
        Self::Database { id, .. } => id@ == asked@,
        Self::Cell | Self::KeyRanges { .. } => true,
    }))]
    pub(crate) fn may_cover_database(&self, asked: [u8; 16]) -> bool {
        match self {
            Self::Database { id, .. } => matches!(compare(id, &asked), Ordering::Equal),
            Self::Cell | Self::KeyRanges { .. } => true,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > 0 && strict))]
pub(super) fn pool_set_valid(count: usize, strict: bool) -> bool {
    count != 0 && strict
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> listed != Some(false)))]
pub(super) fn pool_allowed(listed: Option<bool>) -> bool {
    match listed {
        None => true,
        Some(member) => member,
    }
}
