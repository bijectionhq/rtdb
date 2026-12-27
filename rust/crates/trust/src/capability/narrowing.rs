//! What a link of a capability chain may take from the link above it.
//!
//! No link gives its holder a database, a key range, a right, an access or a time that the link above it does not give.
//! A target is the extent that it needs, so [`covers`] decides both whether a link narrows its parent and whether a leaf
//! admits a target: what a leaf admits, each link above it admits. The Verus area `capability_narrowing` proves it for a chain
//! of any length. It trusts the caller for the pools and the labels, which are compared as sets.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::{key_range::KeyRange, lex_native};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::rights::RightSet;
#[cfg(verus_keep_ghost)]
use crate::rights::Right;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DUE_TICKET_MICROS: i64 = 30_000_000;
/// The longest a chain's leaf may live past the instant it is admitted: a leaf is minted per use.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_LEAF_MICROS: i64 = 300_000_000;
/// The longest that any delegation of a chain may still have to live when the chain is admitted. An issuer that signs a longer
/// one has a chain that nobody admits, so a delegation that is lost or forgotten ends within a day of its last use.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_CAPABILITY_HORIZON_MICROS: i64 = 86_400_000_000;

/// What a link reaches, or what a target needs.
#[derive(Clone, Copy)]
pub(super) enum Extent<'a> {
    /// Every database and range of the cell, and what belongs to no single database.
    Cell,
    Ranges(&'a [KeyRange]),
    Database { id: &'a [u8], birth_key: &'a [u8] },
}

/// What a link passes on beside its extent.
#[derive(Clone, Copy)]
pub(super) struct Passed {
    pub(super) rights: RightSet,
    /// The access bits, which only a chain under the assignment root carries.
    pub(super) access: Option<u16>,
    pub(super) expires_at: i64,
}

/// Whose root signs the chain of a leaf.
#[derive(Clone, Copy)]
pub(super) enum Issuer {
    Operator,
    /// A pool signs a leaf of its own, for one database.
    PoolSigner { direct: bool, one_database: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn one_holds(ranges: Seq<KeyRange>, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < ranges.len() && (#[trigger] ranges[i]).holds(key)
}

pub(super) open spec fn one_spans(ranges: Seq<KeyRange>, inner: KeyRange) -> bool {
    exists|i: int| 0 <= i < ranges.len() && (#[trigger] ranges[i]).spans(inner)
}

impl Extent<'_> {
    pub(super) open spec fn reaches_database(self, id: Seq<u8>, birth_key: Seq<u8>) -> bool {
        match self {
            Extent::Cell => true,
            Extent::Ranges(ranges) => one_holds(ranges@, birth_key),
            Extent::Database { id: own, birth_key: key } => own@ == id && key@ == birth_key,
        }
    }

    /// Whether it reaches whatever database is born at `key`, as a feed over a range does.
    pub(super) open spec fn reaches_key(self, key: Seq<u8>) -> bool {
        match self {
            Extent::Cell => true,
            Extent::Ranges(ranges) => one_holds(ranges@, key),
            Extent::Database { .. } => false,
        }
    }
}

pub(super) open spec fn covered(outer: Extent<'_>, inner: Extent<'_>) -> bool {
    match (outer, inner) {
        (Extent::Cell, _) => true,
        (Extent::Ranges(ranges), Extent::Ranges(asked)) =>
            forall|n: int| 0 <= n < asked@.len() ==> one_spans(ranges@, #[trigger] asked@[n]),
        (Extent::Ranges(ranges), Extent::Database { id, birth_key }) => one_holds(ranges@, birth_key@),
        (Extent::Database { id, birth_key }, Extent::Database { id: other, birth_key: key }) =>
            id@ == other@ && birth_key@ == key@,
        (_, _) => false,
    }
}

/// Only a chain under the assignment root has an access. There each link has one, within that of the link above.
pub(super) open spec fn access_kept(assigned: bool, above: Option<u16>, link: Option<u16>) -> bool {
    match link {
        None => !assigned,
        Some(bits) => assigned && match above {
            None => true,
            Some(parent) => parent & bits == bits,
        },
    }
}

/// `link` holds no right, no access and no time that `above` does not.
pub(super) open spec fn narrowed(assigned: bool, above: Passed, link: Passed) -> bool {
    &&& forall|right: Right| #[trigger] link.rights.holds(right) ==> above.rights.holds(right)
    &&& link.expires_at <= above.expires_at
    &&& access_kept(assigned, above.access, link.access)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_holds(ranges@, key@)))]
fn some_range_holds(ranges: &[KeyRange], key: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= ranges@.len(),
            forall|j: int| 0 <= j < i ==> !(#[trigger] ranges@[j]).holds(key@),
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_spans(ranges@, *inner)))]
fn some_range_spans(ranges: &[KeyRange], inner: &KeyRange) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= ranges@.len(),
            forall|j: int| 0 <= j < i ==> !(#[trigger] ranges@[j]).spans(*inner),
        decreases ranges@.len() - i,
    ))]
    while i < ranges.len() {
        if ranges[i].covers(inner) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(ranges@[i as int].spans(*inner)); }
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|n: int| 0 <= n < asked@.len() ==> one_spans(ranges@, #[trigger] asked@[n])),
))]
fn each_range_spanned(ranges: &[KeyRange], asked: &[KeyRange]) -> bool {
    let mut n = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            n <= asked@.len(),
            forall|m: int| 0 <= m < n ==> one_spans(ranges@, #[trigger] asked@[m]),
        decreases asked@.len() - n,
    ))]
    while n < asked.len() {
        if !some_range_spans(ranges, &asked[n]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!one_spans(ranges@, asked@[n as int])); }
            return false;
        }
        n += 1;
    }
    true
}

/// Whether `outer` reaches all that `inner` reaches. A range counts as covered only if one range of `outer` holds all of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == covered(outer, inner)))]
pub(super) fn covers(outer: Extent<'_>, inner: Extent<'_>) -> bool {
    match (outer, inner) {
        (Extent::Cell, _) => true,
        (Extent::Ranges(ranges), Extent::Ranges(asked)) => each_range_spanned(ranges, asked),
        (Extent::Ranges(ranges), Extent::Database { birth_key, .. }) => some_range_holds(ranges, birth_key),
        (Extent::Database { id, birth_key }, Extent::Database { id: other, birth_key: key }) => {
            matches!(lex_native::compare(id, other), Ordering::Equal)
                && matches!(lex_native::compare(birth_key, key), Ordering::Equal)
        }
        (_, _) => false,
    }
}

/// Whether `link` takes no more than `above` passes on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> narrowed(assigned, above, link),
        out == (above.rights.covers(link.rights) && link.expires_at <= above.expires_at
            && access_kept(assigned, above.access, link.access)),
))]
fn narrows(assigned: bool, above: Passed, link: Passed) -> bool {
    let access = match (above.access, link.access) {
        (_, None) => !assigned,
        (None, Some(_)) => assigned,
        (Some(parent), Some(bits)) => assigned && parent & bits == bits,
    };
    let kept = link.rights.is_subset_of(above.rights) && link.expires_at <= above.expires_at && access;
    #[cfg(verus_keep_ghost)]
    proof! {
        if kept {
            assert forall|right: Right| #[trigger] link.rights.holds(right) implies above.rights.holds(right) by {
                above.rights.covered_holds(link.rights, right);
            }
        }
    }
    kept
}

/// Whether `expires_at` lies after `now` and at most `limit` after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= limit,
    ensures out == (now < expires_at && expires_at - now <= limit),
))]
fn ends_within(now: i64, expires_at: i64, limit: i64) -> bool {
    now < expires_at && match now.checked_add(limit) {
        Some(latest) => expires_at <= latest,
        None => true,
    }
}

/// Leave thirty seconds for a pool whose clock trails the issuer's.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const CLOCK_MARGIN_MICROS: i64 = 30_000_000;

/// The earliest of the requested deadline, parent expiry and the last instant safe for a slow pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= requested, out <= parent,
        out - now <= MAX_LEAF_MICROS - CLOCK_MARGIN_MICROS,
        out == requested || out == parent || out - now == MAX_LEAF_MICROS - CLOCK_MARGIN_MICROS,
))]
pub(super) fn read_expiry(now: i64, requested: i64, parent: i64) -> i64 {
    let end = if requested < parent { requested } else { parent };
    match now.checked_add(MAX_LEAF_MICROS - CLOCK_MARGIN_MICROS) {
        Some(limit) => if limit < end { limit } else { end },
        None => end,
    }
}

/// Whether a delegation under `above` stands at `now`. It has not ended, and it ends within the horizon.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> narrowed(assigned, above, link) && now < link.expires_at,
        out == (above.rights.covers(link.rights) && link.expires_at <= above.expires_at
            && access_kept(assigned, above.access, link.access) && now < link.expires_at
            && link.expires_at - now <= MAX_CAPABILITY_HORIZON_MICROS),
))]
pub(super) fn delegation_stands(assigned: bool, above: Passed, link: Passed, now: i64) -> bool {
    narrows(assigned, above, link) && ends_within(now, link.expires_at, MAX_CAPABILITY_HORIZON_MICROS)
}

/// Whether a leaf under `above` stands at `now`. A leaf ends soon, and that of a pool signer sooner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> narrowed(assigned, above, leaf) && now < leaf.expires_at,
        out ==> leaf.expires_at - now <= MAX_LEAF_MICROS,
        out ==> match issuer {
            Issuer::Operator => true,
            Issuer::PoolSigner { direct, one_database } =>
                direct && one_database && leaf.expires_at - now <= DUE_TICKET_MICROS,
        },
))]
pub(super) fn leaf_stands(assigned: bool, above: Passed, leaf: Passed, now: i64, issuer: Issuer) -> bool {
    narrows(assigned, above, leaf) && match issuer {
        Issuer::Operator => ends_within(now, leaf.expires_at, MAX_LEAF_MICROS),
        Issuer::PoolSigner { direct, one_database } => {
            direct && one_database && ends_within(now, leaf.expires_at, DUE_TICKET_MICROS)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match access {
        None => !assigned,
        Some(bits) => assigned && bits & read == read,
    }),
))]
pub(super) fn read_access_allowed(assigned: bool, access: Option<u16>, read: u16) -> bool {
    match access {
        Some(bits) => assigned && (bits & read) == read,
        None => !assigned,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cell && root && issued == named && delegate && read && protected),
))]
pub(super) fn read_parent(
    cell: bool, root: bool, issued: u64, named: u64, delegate: bool, read: bool, protected: bool,
) -> bool {
    issued == named && cell && root && delegate && read && protected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (nonzero && valid && covered && now < end),
))]
pub(super) fn read_target(nonzero: bool, valid: bool, covered: bool, now: i64, end: i64) -> bool {
    end > now && nonzero && valid && covered
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_expiry_clips_to_the_earliest_representable_limit() {
        let last = i64::MAX;
        assert_eq!(read_expiry(last - 1, last, last), last);
        assert_eq!(read_expiry(last - 3, last - 1, last), last - 1);
        assert_eq!(read_expiry(last - 3, last, last - 2), last - 2);
        assert_eq!(read_expiry(i64::MIN, last, last), i64::MIN + 270_000_000);
    }

    #[test]
    fn a_leaf_near_the_last_instant_keeps_its_limit() {
        for (now, expires_at, limit, stands) in [
            (0, 5, 5, true), (0, 6, 5, false), (5, 5, 5, false), (6, 5, 5, false),
            (i64::MAX - 3, i64::MAX, 5, true), (i64::MAX, i64::MAX, 5, false),
            (i64::MIN, i64::MAX, 5, false), (-3, 2, 5, true), (-4, 2, 5, false),
        ] {
            assert_eq!(ends_within(now, expires_at, limit), stands, "{now} {expires_at} {limit}");
        }
    }

    #[test]
    fn a_delegation_ends_within_the_horizon() {
        let above = Passed { rights: RightSet::ALL, access: None, expires_at: i64::MAX };
        let until = |expires_at| Passed { expires_at, ..above };
        assert!(delegation_stands(false, above, until(7 + MAX_CAPABILITY_HORIZON_MICROS), 7));
        assert!(!delegation_stands(false, above, until(8 + MAX_CAPABILITY_HORIZON_MICROS), 7));
        assert!(!delegation_stands(false, above, above, 7), "a delegation without an end");
        assert!(!delegation_stands(false, above, until(7), 7));
    }

    #[test]
    fn a_link_takes_no_right_time_or_access_that_its_parent_lacks() {
        use crate::rights::Right;
        let read = RightSet::only(Right::Read);
        let above = Passed { rights: read.with(Right::Write), access: Some(3), expires_at: 9 };
        let link = Passed { rights: read, access: Some(1), expires_at: 9 };
        assert!(narrows(true, above, link) && narrows(true, above, above));
        assert!(!narrows(true, link, above), "a right more");
        assert!(!narrows(true, above, Passed { expires_at: 10, ..link }));
        assert!(!narrows(true, above, Passed { access: Some(5), ..link }));
        assert!(!narrows(true, above, Passed { access: None, ..link }), "an assigned chain names its access");
        assert!(!narrows(false, Passed { access: None, ..above }, link), "no other chain has one");
        assert!(narrows(true, Passed { access: None, ..above }, link), "the root has none");
    }
}
