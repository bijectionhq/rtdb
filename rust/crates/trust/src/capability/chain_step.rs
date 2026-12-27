//! Whether a link of a capability chain joins the link above it, and what the parts of a grant may look like.
//!
//! A link joins if it names the same cell, root and version and the digest of the link above, if each pool, database, range
//! and label that it reaches is reached above, and if it takes no further right, access or time ([`super::narrowing`]). So
//! a chain gives no more than its narrowest link. The Verus area `capability_chain` proves that for a chain of any length.
//!
//! [`delegations_join`] and [`chain_joins`] walk a whole chain and compare each link with the one directly above it. They
//! take links whose signatures stand, which is the caller's fact.
//!
//! Pools and labels come as lists of bytes. An answer that a list holds a name is right for every list. That a refusal is
//! right needs the lists in ascending order, as an ordered set gives them.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::lex_native;
#[cfg(verus_keep_ghost)]
use rtdb_value::lex::{before, order, transitive};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::narrowing::{self, Extent, Issuer, Passed};
#[cfg(verus_keep_ghost)]
use super::narrowing::{DUE_TICKET_MICROS, MAX_CAPABILITY_HORIZON_MICROS, MAX_LEAF_MICROS, access_kept, covered, narrowed};
use crate::rights::{Right, RightSet};

/// The most bytes of an encoded chain.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_CHAIN_BYTES: usize = 16 * 1024;

/// The labels of which a grant reads and writes rows.
#[derive(Clone, Copy)]
pub(super) struct Labels<'a> {
    pub(super) read: &'a [&'a [u8]],
    pub(super) write: &'a [&'a [u8]],
}

/// All that a root or a link passes on. No list of pools is every pool, and no labels are every label.
#[derive(Clone, Copy)]
pub(super) struct Grant<'a> {
    pub(super) pools: Option<&'a [&'a [u8]]>,
    pub(super) extent: Extent<'a>,
    pub(super) labels: Option<Labels<'a>>,
    pub(super) passed: Passed,
}

/// The root that a link names: the signer of one pool, or a root of the cell's set.
#[derive(Clone, Copy)]
pub(super) enum Signer<'a> {
    Pool(&'a [u8]),
    Operator(&'a [u8]),
}

/// Where a link hangs: its cell, its root at one version, and the digest of the link above.
#[derive(Clone, Copy)]
pub(super) struct Place<'a> {
    pub(super) cell: &'a [u8],
    pub(super) signer: Signer<'a>,
    pub(super) root_version: u64,
    pub(super) parent: &'a [u8],
}

/// A delegation whose signature stands: where it says that it hangs, the digest of its own content, and what it passes on.
#[derive(Clone, Copy)]
pub(super) struct Link<'a> {
    pub(super) at: Place<'a>,
    pub(super) digest: &'a [u8],
    pub(super) grant: Grant<'a>,
}

/// The root of a chain: where a link directly under it hangs, and what the root passes on.
#[derive(Clone, Copy)]
pub(super) struct Root<'a> {
    pub(super) at: Place<'a>,
    pub(super) grant: Grant<'a>,
}

/// A leaf whose signature stands: where it says that it hangs, the key that it names, and what it grants.
#[derive(Clone, Copy)]
pub(super) struct Leaf<'a> {
    pub(super) at: Place<'a>,
    pub(super) holder: &'a [u8],
    pub(super) grant: Grant<'a>,
}

/// Who can answer for a root here.
#[derive(Clone, Copy)]
pub(super) enum Answers {
    OwnSigner,
    RootSet,
    Nobody,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn named(held: Seq<&[u8]>, name: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < held.len() && (#[trigger] held[i])@ == name
}

pub(super) open spec fn all_named(held: Seq<&[u8]>, asked: Seq<&[u8]>) -> bool {
    forall|n: int| 0 <= n < asked.len() ==> named(held, (#[trigger] asked[n])@)
}

pub(super) open spec fn rising(list: Seq<&[u8]>) -> bool {
    forall|i: int, j: int| 0 <= i < j < list.len() ==> before((#[trigger] list[i])@, (#[trigger] list[j])@)
}

pub(super) open spec fn names_within(outer: Option<&[&[u8]]>, inner: Option<&[&[u8]]>) -> bool {
    match (outer, inner) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(held), Some(asked)) => all_named(held@, asked@),
    }
}

pub(super) open spec fn labels_within(outer: Option<Labels<'_>>, inner: Option<Labels<'_>>) -> bool {
    match (outer, inner) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(held), Some(asked)) => all_named(held.read@, asked.read@) && all_named(held.write@, asked.write@),
    }
}

pub(super) open spec fn names_rise(list: Option<&[&[u8]]>) -> bool {
    match list { Some(names) => rising(names@), None => true }
}

pub(super) open spec fn labels_rise(labels: Option<Labels<'_>>) -> bool {
    match labels { Some(held) => rising(held.read@) && rising(held.write@), None => true }
}

/// The pools, databases, ranges and labels of `link` are all within those of `above`.
pub(super) open spec fn reach_within(above: Grant<'_>, link: Grant<'_>) -> bool {
    names_within(above.pools, link.pools) && covered(above.extent, link.extent) && labels_within(above.labels, link.labels)
}

/// `link` gives nothing that `above` does not give.
pub(super) open spec fn within(assigned: bool, above: Grant<'_>, link: Grant<'_>) -> bool {
    reach_within(above, link) && narrowed(assigned, above.passed, link.passed)
}

pub(super) open spec fn one_signer(a: Signer<'_>, b: Signer<'_>) -> bool {
    match (a, b) {
        (Signer::Pool(x), Signer::Pool(y)) => x@ == y@,
        (Signer::Operator(x), Signer::Operator(y)) => x@ == y@,
        (_, _) => false,
    }
}

pub(super) open spec fn one_place(a: Place<'_>, b: Place<'_>) -> bool {
    a.cell@ == b.cell@ && one_signer(a.signer, b.signer) && a.root_version == b.root_version && a.parent@ == b.parent@
}

pub(super) open spec fn some_set(bytes: Seq<u8>) -> bool { exists|i: int| 0 <= i < bytes.len() && #[trigger] bytes[i] != 0 }

/// Where the link number `i` has to hang: under the root if it is the first, and else under the link directly above.
pub(super) open spec fn place_under<'a>(root: Root<'a>, links: Seq<Link<'a>>, i: int) -> Place<'a> {
    if i == 0 { root.at } else { Place { parent: links[i - 1].digest, ..root.at } }
}

/// What is passed on to the link number `i`, by the root or by the link directly above.
pub(super) open spec fn grant_over<'a>(root: Root<'a>, links: Seq<Link<'a>>, i: int) -> Grant<'a> {
    if i == 0 { root.grant } else { links[i - 1].grant }
}

/// The link number `i` hangs under the one directly above, gives nothing that this one does not give, has not ended, and
/// ends within the horizon.
pub(super) open spec fn joined(assigned: bool, root: Root<'_>, links: Seq<Link<'_>>, i: int, now: int) -> bool {
    &&& one_place(place_under(root, links, i), links[i].at)
    &&& within(assigned, grant_over(root, links, i), links[i].grant)
    &&& now < links[i].grant.passed.expires_at
    &&& links[i].grant.passed.expires_at - now <= MAX_CAPABILITY_HORIZON_MICROS
}

/// All that the link number `i` is asked for.
pub(super) open spec fn fits(assigned: bool, root: Root<'_>, links: Seq<Link<'_>>, i: int, now: int) -> bool {
    let above = grant_over(root, links, i);
    let link = links[i].grant;
    &&& one_place(place_under(root, links, i), links[i].at)
    &&& reach_within(above, link)
    &&& above.passed.rights.covers(link.passed.rights)
    &&& link.passed.expires_at <= above.passed.expires_at
    &&& access_kept(assigned, above.passed.access, link.passed.access)
    &&& now < link.passed.expires_at
    &&& link.passed.expires_at - now <= MAX_CAPABILITY_HORIZON_MICROS
}

pub(super) open spec fn grant_rises(grant: Grant<'_>) -> bool { names_rise(grant.pools) && labels_rise(grant.labels) }

pub(super) open spec fn all_rise(root: Root<'_>, links: Seq<Link<'_>>) -> bool {
    grant_rises(root.grant) && forall|i: int| 0 <= i < links.len() ==> grant_rises((#[trigger] links[i]).grant)
}

/// A name that lies between two neighbours of a rising list is not in it.
proof fn a_name_in_a_gap_is_absent(held: Seq<&[u8]>, at: int, name: Seq<u8>)
    requires
        rising(held), 0 <= at <= held.len(),
        forall|j: int| 0 <= j < at ==> before((#[trigger] held[j])@, name),
        at < held.len() ==> before(name, held[at]@),
    ensures !named(held, name),
{
    assert forall|i: int| 0 <= i < held.len() implies (#[trigger] held[i])@ != name by {
        if i > at { transitive(name, held[at]@, held[i]@); }
        order(held[i]@, name);
    }
}

} // verus!

/// Whether `name` is in `held`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == named(held@, name@)))]
fn holds_name(held: &[&[u8]], name: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= held@.len(),
            forall|j: int| 0 <= j < i ==> (#[trigger] held@[j])@ != name@,
        decreases held@.len() - i,
    ))]
    while i < held.len() {
        if matches!(lex_native::compare(held[i], name), Ordering::Equal) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(held@[i as int]@ == name@); }
            return true;
        }
        i += 1;
    }
    false
}

/// Whether each name of `asked` is in `held`. One pass over both lists.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> all_named(held@, asked@),
        rising(held@) && rising(asked@) ==> out == all_named(held@, asked@),
))]
fn holds_each(held: &[&[u8]], asked: &[&[u8]]) -> bool {
    let mut i = 0usize;
    let mut n = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= held@.len(), n <= asked@.len(),
            forall|m: int| 0 <= m < n ==> named(held@, (#[trigger] asked@[m])@),
            rising(held@) && rising(asked@) && n < asked@.len() ==>
                forall|j: int| 0 <= j < i ==> before((#[trigger] held@[j])@, asked@[n as int]@),
        decreases (asked@.len() - n) + (held@.len() - i),
    ))]
    while n < asked.len() {
        if i == held.len() {
            #[cfg(verus_keep_ghost)]
            proof! {
                if rising(held@) && rising(asked@) {
                    a_name_in_a_gap_is_absent(held@, i as int, asked@[n as int]@);
                    assert(!all_named(held@, asked@));
                }
            }
            return false;
        }
        match lex_native::compare(held[i], asked[n]) {
            Ordering::Less => i += 1,
            Ordering::Equal => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(held@[i as int]@ == asked@[n as int]@);
                    assert(named(held@, asked@[n as int]@));
                    if rising(held@) && rising(asked@) && n + 1 < asked@.len() {
                        assert(before(asked@[n as int]@, asked@[n as int + 1]@));
                        assert forall|j: int| 0 <= j < i implies before((#[trigger] held@[j])@, asked@[n as int + 1]@) by {
                            transitive(held@[j]@, asked@[n as int]@, asked@[n as int + 1]@);
                        }
                    }
                }
                n += 1;
            }
            Ordering::Greater => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    if rising(held@) && rising(asked@) {
                        a_name_in_a_gap_is_absent(held@, i as int, asked@[n as int]@);
                        assert(!all_named(held@, asked@));
                    }
                }
                return false;
            }
        }
    }
    true
}

/// Whether `outer` holds the one name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match outer { Some(held) => named(held@, name@), None => true }))]
pub(super) fn names_admit(outer: Option<&[&[u8]]>, name: &[u8]) -> bool {
    match outer {
        Some(held) => holds_name(held, name),
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> names_within(outer, inner),
        names_rise(outer) && names_rise(inner) ==> out == names_within(outer, inner),
))]
pub(super) fn names_cover(outer: Option<&[&[u8]]>, inner: Option<&[&[u8]]>) -> bool {
    match (outer, inner) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(held), Some(asked)) => holds_each(held, asked),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> labels_within(outer, inner),
        labels_rise(outer) && labels_rise(inner) ==> out == labels_within(outer, inner),
))]
pub(super) fn labels_cover(outer: Option<Labels<'_>>, inner: Option<Labels<'_>>) -> bool {
    match (outer, inner) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(held), Some(asked)) => holds_each(held.read, asked.read) && holds_each(held.write, asked.write),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> reach_within(above, link),
        names_rise(above.pools) && names_rise(link.pools) && labels_rise(above.labels) && labels_rise(link.labels)
            ==> out == reach_within(above, link),
))]
fn reaches(above: Grant<'_>, link: Grant<'_>) -> bool {
    names_cover(above.pools, link.pools) && narrowing::covers(above.extent, link.extent) && labels_cover(above.labels, link.labels)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a@ == b@)))]
fn same(a: &[u8], b: &[u8]) -> bool {
    matches!(lex_native::compare(a, b), Ordering::Equal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_place(a, b)))]
fn same_place(a: Place<'_>, b: Place<'_>) -> bool {
    let signer = match (a.signer, b.signer) {
        (Signer::Pool(x), Signer::Pool(y)) => same(x, y),
        (Signer::Operator(x), Signer::Operator(y)) => same(x, y),
        (_, _) => false,
    };
    signer && a.root_version == b.root_version && same(a.cell, b.cell) && same(a.parent, b.parent)
}

/// Whether the delegation `link`, which names `at`, joins `above` at `now`. `expected` is where it has to hang.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> one_place(expected, at) && within(assigned, above, link) && now < link.passed.expires_at,
        out ==> link.passed.expires_at - now <= MAX_CAPABILITY_HORIZON_MICROS,
        names_rise(above.pools) && names_rise(link.pools) && labels_rise(above.labels) && labels_rise(link.labels) ==>
            out == (one_place(expected, at) && reach_within(above, link) && above.passed.rights.covers(link.passed.rights)
                && link.passed.expires_at <= above.passed.expires_at
                && access_kept(assigned, above.passed.access, link.passed.access) && now < link.passed.expires_at
                && link.passed.expires_at - now <= MAX_CAPABILITY_HORIZON_MICROS),
))]
fn delegation_joins(
    assigned: bool, expected: Place<'_>, at: Place<'_>, above: Grant<'_>, link: Grant<'_>, now: i64,
) -> bool {
    same_place(expected, at) && reaches(above, link)
        && narrowing::delegation_stands(assigned, above.passed, link.passed, now)
}

/// Whether `leaf`, which names `at` and the key `holder`, joins `above` at `now` for the caller that proved the key `proved`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> one_place(expected, at) && holder@ == proved@,
        out ==> within(assigned, above, leaf) && now < leaf.passed.expires_at,
        out ==> leaf.passed.expires_at - now <= MAX_LEAF_MICROS,
        out ==> match issuer {
            Issuer::Operator => true,
            Issuer::PoolSigner { direct, one_database } =>
                direct && one_database && leaf.passed.expires_at - now <= DUE_TICKET_MICROS,
        },
))]
#[allow(clippy::too_many_arguments)]
fn leaf_joins(
    assigned: bool, expected: Place<'_>, at: Place<'_>, holder: &[u8], proved: &[u8], above: Grant<'_>, leaf: Grant<'_>,
    now: i64, issuer: Issuer,
) -> bool {
    same_place(expected, at) && same(holder, proved) && reaches(above, leaf)
        && narrowing::leaf_stands(assigned, above.passed, leaf.passed, now, issuer)
}

/// Where the link number `i` has to hang and what it is compared with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i <= links@.len(),
    ensures out.0 == place_under(root, links@, i as int), out.1 == grant_over(root, links@, i as int),
))]
fn directly_above<'a>(root: Root<'a>, links: &[Link<'a>], i: usize) -> (Place<'a>, Grant<'a>) {
    if i == 0 { return (root.at, root.grant); }
    let above = links[i - 1];
    let at = Place { cell: root.at.cell, signer: root.at.signer, root_version: root.at.root_version, parent: above.digest };
    (at, above.grant)
}

/// Whether `links` hang together at `now`: the first is compared with the root and each later one with the link directly
/// above, and none is left out. That each signature stands, under the root's rule or the key of the link above, is the
/// caller's fact: `Delegations::signed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> forall|i: int| 0 <= i < links@.len() ==> #[trigger] joined(assigned, root, links@, i, now as int),
        all_rise(root, links@) ==>
            out == (forall|i: int| 0 <= i < links@.len() ==> #[trigger] fits(assigned, root, links@, i, now as int)),
))]
pub(super) fn delegations_join<'a>(assigned: bool, root: Root<'a>, links: &[Link<'a>], now: i64) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= links@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] joined(assigned, root, links@, j, now as int),
            all_rise(root, links@) ==> forall|j: int| 0 <= j < i ==> #[trigger] fits(assigned, root, links@, j, now as int),
        decreases links@.len() - i,
    ))]
    while i < links.len() {
        let (at, above) = directly_above(root, links, i);
        let link = links[i];
        let joins = delegation_joins(assigned, at, link.at, above, link.grant, now);
        #[cfg(verus_keep_ghost)]
        proof! {
            if all_rise(root, links@) {
                assert(grant_rises(links@[i as int].grant));
                if i > 0 { assert(grant_rises(links@[i as int - 1].grant)); }
            }
        }
        if !joins {
            #[cfg(verus_keep_ghost)]
            proof! { assert(all_rise(root, links@) ==> !fits(assigned, root, links@, i as int, now as int)); }
            return false;
        }
        i += 1;
    }
    true
}

/// Whether the whole chain stands at `now` for the caller that proved the key `proved`: its delegations hang together, and
/// its leaf joins the last of them, or the root where there is none. The signatures are the caller's fact here too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> forall|i: int| 0 <= i < links@.len() ==> #[trigger] joined(assigned, root, links@, i, now as int),
        out ==> one_place(place_under(root, links@, links@.len() as int), leaf.at) && leaf.holder@ == proved@,
        out ==> within(assigned, grant_over(root, links@, links@.len() as int), leaf.grant),
        out ==> now < leaf.grant.passed.expires_at && leaf.grant.passed.expires_at - now <= MAX_LEAF_MICROS,
        out ==> match issuer {
            Issuer::Operator => true,
            Issuer::PoolSigner { direct, one_database } =>
                direct && one_database && leaf.grant.passed.expires_at - now <= DUE_TICKET_MICROS,
        },
))]
pub(super) fn chain_joins<'a>(
    assigned: bool, root: Root<'a>, links: &[Link<'a>], leaf: Leaf<'a>, proved: &[u8], now: i64, issuer: Issuer,
) -> bool {
    let (at, above) = directly_above(root, links, links.len());
    delegations_join(assigned, root, links, now)
        && leaf_joins(assigned, at, leaf.at, leaf.holder, proved, above, leaf.grant, now, issuer)
}

/// Who answers for the root `signer` in `pool`. The signer of another pool is known to nobody here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match signer {
        Signer::Pool(named) => if named@ == pool@ { Answers::OwnSigner } else { Answers::Nobody },
        Signer::Operator(_) => Answers::RootSet,
    },
))]
pub(super) fn answers_for(signer: Signer<'_>, pool: &[u8]) -> Answers {
    match signer {
        Signer::Pool(named) => if same(named, pool) { Answers::OwnSigner } else { Answers::Nobody },
        Signer::Operator(_) => Answers::RootSet,
    }
}

/// Whether the leaf's `right` lies beyond the ceiling of its root, so that a birth has to grant it too. Only the assignment
/// root lets a link pass on such a right. A root without a ceiling here has granted nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (assigned && leaf.holds(right) && match ceiling { Some(held) => !held.holds(right), None => true }),
))]
pub(super) fn waits_for_birth(assigned: bool, ceiling: Option<RightSet>, leaf: RightSet, right: Right) -> bool {
    assigned && leaf.contains(right) && match ceiling {
        Some(held) => !held.contains(right),
        None => true,
    }
}

/// Whether an extent is well formed: at most `most` ranges and at least one, or an id that is not zero with a birth key of 1
/// to `longest` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match extent {
        Extent::Cell => true,
        Extent::Ranges(ranges) => 1 <= ranges@.len() <= most,
        Extent::Database { id, birth_key } => some_set(id@) && 1 <= birth_key@.len() <= longest,
    },
))]
pub(super) fn extent_valid(extent: Extent<'_>, most: usize, longest: usize) -> bool {
    match extent {
        Extent::Cell => true,
        Extent::Ranges(ranges) => 1 <= ranges.len() && ranges.len() <= most,
        Extent::Database { id, birth_key } => is_set(id) && 1 <= birth_key.len() && birth_key.len() <= longest,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == some_set(bytes@)))]
fn is_set(bytes: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] bytes@[j] == 0,
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        if bytes[i] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[i as int] != 0); }
            return true;
        }
        i += 1;
    }
    false
}

/// Whether `names` are at most `most`, each of 1 to `longest` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (names@.len() <= most && forall|i: int| 0 <= i < names@.len() ==> 1 <= (#[trigger] names@[i])@.len() <= longest),
))]
pub(super) fn names_valid(names: &[&[u8]], most: usize, longest: usize) -> bool {
    if names.len() > most { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= names@.len(),
            forall|j: int| 0 <= j < i ==> 1 <= (#[trigger] names@[j])@.len() <= longest,
        decreases names@.len() - i,
    ))]
    while i < names.len() {
        let length = names[i].len();
        if length == 0 || length > longest {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!(1 <= names@[i as int]@.len() <= longest)); }
            return false;
        }
        i += 1;
    }
    true
}

/// Whether an encoded chain of `length` bytes is read or made at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (length <= 16 * 1024)))]
pub(super) fn size_fits(length: usize) -> bool {
    length <= MAX_CHAIN_BYTES
}

/// Only an operator chain identifies a tenant, at its first delegation or its direct leaf.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match issuer {
        Issuer::Operator => if first is Some { first } else { Some(holder) },
        Issuer::PoolSigner { .. } => None,
    },
))]
pub(super) fn tenant_candidate<T>(issuer: Issuer, holder: T, first: Option<T>) -> Option<T> {
    match (issuer, first) {
        (Issuer::Operator, Some(delegate)) => Some(delegate),
        (Issuer::Operator, None) => Some(holder),
        (Issuer::PoolSigner { .. }, _) => None,
    }
}

/// Only the terminal grant of a verified prefix or chain can authorize the serving pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if admitted { Some(grant) } else { None }),
))]
pub(super) fn for_pool<T>(grant: T, admitted: bool) -> Option<T> {
    if admitted { Some(grant) } else { None }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_holds_another_only_with_each_of_its_names() {
        let all: [&[u8]; 4] = [b"a", b"b", b"ba", b"c"];
        for taken in 0..16_u8 {
            let held: Vec<&[u8]> = all.iter().enumerate().filter(|(at, _)| taken & 1 << at != 0).map(|(_, name)| *name).collect();
            for wanted in 0..16_u8 {
                let asked: Vec<&[u8]> = all.iter().enumerate().filter(|(at, _)| wanted & 1 << at != 0).map(|(_, name)| *name).collect();
                assert_eq!(holds_each(&held, &asked), taken & wanted == wanted, "{taken:b} {wanted:b}");
            }
        }
    }

    #[test]
    fn no_list_is_every_name_and_an_empty_one_is_none() {
        let one: &[&[u8]] = &[b"a"];
        assert!(names_cover(None, None) && names_cover(None, Some(one)) && names_cover(Some(one), Some(&[])));
        assert!(!names_cover(Some(one), None) && !names_cover(Some(&[]), Some(one)));
        assert!(names_admit(None, b"b") && names_admit(Some(one), b"a") && !names_admit(Some(one), b"b"));
    }

    #[test]
    fn each_link_is_compared_with_the_one_directly_above() {
        let place = |parent: &'static [u8]| Place { cell: b"cell", signer: Signer::Operator(b"root"), root_version: 1, parent };
        let grant = |expires_at| Grant {
            pools: None, extent: Extent::Cell, labels: None,
            passed: Passed { rights: RightSet::only(Right::Read), access: None, expires_at },
        };
        let joins = |links: [(&'static [u8], i64); 3]| {
            let digests: [&[u8]; 3] = [b"1", b"2", b"3"];
            let links: Vec<Link<'_>> = links.into_iter().zip(digests)
                .map(|((parent, expires_at), digest)| Link { at: place(parent), digest, grant: grant(expires_at) }).collect();
            delegations_join(false, Root { at: place(b"0"), grant: grant(100) }, &links, 5)
        };
        assert!(joins([(b"0", 90), (b"1", 80), (b"2", 70)]));
        assert!(!joins([(b"0", 101), (b"1", 80), (b"2", 70)]), "the first is wider than the root");
        assert!(!joins([(b"0", 80), (b"1", 90), (b"2", 70)]), "the second fits the root and not the first");
        assert!(!joins([(b"0", 90), (b"1", 70), (b"2", 80)]), "the last fits the first and not the second");
        assert!(!joins([(b"0", 90), (b"1", 80), (b"1", 70)]), "the last names the first as the one above it");
        assert!(!joins([(b"0", 90), (b"2", 80), (b"2", 70)]), "the second names itself");
        assert!(!joins([(b"0", 90), (b"1", 80), (b"2", 5)]), "the last has ended");
        assert!(delegations_join(false, Root { at: place(b"0"), grant: grant(100) }, &[], 5));
    }
}
