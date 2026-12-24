//! Cell-scoped terminal facts shared by Control observations and ordered admission.
//!
//! A row that is held stays as it is: `observe` adds the row of a principal without one, and refuses another row of a
//! principal that has one.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_value::{error::{Anomaly, Kind, Result, UnavailableKind}, hash::Digest, lawful_keys::UuidKey};
#[cfg(verus_keep_ghost)]
use rtdb_value::byte_order_keys::{arrays_are_ordered, byte_order, byte_strings_compare_lexicographically};
#[cfg(verus_keep_ghost)]
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TerminalPrincipalRevocation {
    cell: String,
    principal: Digest,
    #[serde(with = "stored_id")]
    revocation_id: UuidKey,
}

/// A row is stored with its id as a [`Uuid`].
mod stored_id {
    use rtdb_value::lawful_keys::UuidKey;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use uuid::Uuid;

    pub(super) fn serialize<S: Serializer>(id: &UuidKey, serializer: S) -> Result<S::Ok, S::Error> {
        Uuid::from_bytes(id.0).serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<UuidKey, D::Error> {
        Uuid::deserialize(deserializer).map(UuidKey::from)
    }
}

/// A passive fold. A Control snapshot builds one from verified rows; a database
/// builds one from authenticated log sections at its own predecessor.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PrincipalRevocations {
    cell: String,
    rows: BTreeMap<Digest, TerminalPrincipalRevocation>,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

impl TerminalPrincipalRevocation {
    pub closed spec fn of_cell(self) -> Seq<char> { self.cell@ }

    pub closed spec fn digest(self) -> Digest { self.principal }

    pub closed spec fn id(self) -> Seq<u8> { self.revocation_id.0@ }

    /// Its id is not the nil one.
    pub open spec fn identified(self) -> bool { self.id() != nil() }
}

pub open spec fn nil() -> Seq<u8> { Seq::new(16, |i: int| 0u8) }

/// Both state one revocation.
pub open spec fn one_row(a: TerminalPrincipalRevocation, b: TerminalPrincipalRevocation) -> bool {
    a.of_cell() == b.of_cell() && a.digest()@ == b.digest()@ && a.id() == b.id()
}

/// Each row comes before the next one in the order of the principals, and none comes twice.
pub open spec fn in_order(rows: Seq<&TerminalPrincipalRevocation>) -> bool {
    forall|i: int, j: int| 0 <= i < j < rows.len() ==>
        byte_order((#[trigger] rows[i]).digest()@, (#[trigger] rows[j]).digest()@) == Ordering::Less
}

impl PrincipalRevocations {
    pub closed spec fn cell_text(self) -> Seq<char> { self.cell@ }

    /// The row of each principal that has one.
    pub closed spec fn held(self) -> Map<Digest, TerminalPrincipalRevocation> { self.rows@ }

    /// Each row stands under its own principal, is of this cell and has an id.
    pub closed spec fn stands(self) -> bool {
        &&& btree_map_inv(&self.rows)
        &&& keyed(self.rows@)
        &&& forall|p: Digest| #[trigger] self.rows@.contains_key(p) ==>
            self.rows@[p].of_cell() == self.cell@ && self.rows@[p].identified()
    }

    /// `row` is held, and as it is.
    pub open spec fn has(self, row: TerminalPrincipalRevocation) -> bool {
        self.held().contains_key(row.digest()) && one_row(self.held()[row.digest()], row)
    }

    /// `other` holds another row of a principal that has one here.
    pub open spec fn contradicts(self, other: Self) -> bool {
        exists|p: Digest| #[trigger] other.held().contains_key(p) && self.held().contains_key(p)
            && !one_row(self.held()[p], other.held()[p])
    }
}

spec fn keyed(held: Map<Digest, TerminalPrincipalRevocation>) -> bool {
    forall|p: Digest| #[trigger] held.contains_key(p) ==> held[p].digest() == p
}

/// `walk` gives the rows of `held` in the order of `keys`.
spec fn walked(
    held: Map<Digest, TerminalPrincipalRevocation>, walk: Seq<&TerminalPrincipalRevocation>, keys: Seq<Digest>,
) -> bool {
    &&& keys.to_set() == held.dom()
    &&& keys.len() == walk.len()
    &&& forall|i: int| 0 <= i < walk.len() ==> *(#[trigger] walk[i]) == held[keys[i]]
}

/// `walk` is every row of `held`, once and in order.
spec fn listed(held: Map<Digest, TerminalPrincipalRevocation>, walk: Seq<&TerminalPrincipalRevocation>) -> bool {
    &&& in_order(walk)
    &&& forall|i: int| 0 <= i < walk.len() ==>
        held.contains_key((#[trigger] walk[i]).digest()) && held[walk[i].digest()] == *walk[i]
    &&& forall|p: Digest| #[trigger] held.contains_key(p) ==> exists|i: int| 0 <= i < walk.len() && (#[trigger] walk[i]).digest() == p
}

proof fn a_walk_lists_every_row(held: Map<Digest, TerminalPrincipalRevocation>, walk: Seq<&TerminalPrincipalRevocation>)
    requires keyed(held), exists|keys: Seq<Digest>| #[trigger] increasing_seq(keys) && walked(held, walk, keys),
    ensures listed(held, walk),
{
    let keys = choose|keys: Seq<Digest>| #[trigger] increasing_seq(keys) && walked(held, walk, keys);
    arrays_are_ordered::<32>();
    byte_strings_compare_lexicographically::<32>();
    axiom_increasing_seq_meaning(keys);
    assert forall|i: int| 0 <= i < walk.len() implies
        held.contains_key((#[trigger] walk[i]).digest()) && held[walk[i].digest()] == *walk[i] && walk[i].digest() == keys[i] by {
        assert(keys.contains(keys[i]));
        assert(keys.to_set().contains(keys[i]));
        assert(held.contains_key(keys[i]));
    }
    assert forall|p: Digest| #[trigger] held.contains_key(p) implies
        exists|i: int| 0 <= i < walk.len() && (#[trigger] walk[i]).digest() == p by {
        assert(keys.to_set().contains(p));
        let i = choose|i: int| 0 <= i < keys.len() && keys[i] == p;
        assert(walk[i].digest() == p);
    }
    assert forall|i: int, j: int| 0 <= i < j < walk.len() implies
        byte_order((#[trigger] walk[i]).digest()@, (#[trigger] walk[j]).digest()@) == Ordering::Less by {
        assert(walk[i].digest() == keys[i] && walk[j].digest() == keys[j]);
        assert(vstd::std_specs::cmp::OrdSpec::cmp_spec(&keys[i], &keys[j]) is Less);
    }
}

/// The row at `j` of `walk` is held already, or is one of those `taken`.
spec fn accounted(
    known: PrincipalRevocations, walk: Seq<&TerminalPrincipalRevocation>, taken: Seq<int>, j: int,
) -> bool {
    known.has(*walk[j]) || exists|m: int| 0 <= m < taken.len() && #[trigger] taken[m] == j
}

/// `rows` are the rows of `walk` at the places `taken`, which rise and stay below `end`.
spec fn picked(rows: Seq<&TerminalPrincipalRevocation>, walk: Seq<&TerminalPrincipalRevocation>, taken: Seq<int>, end: int) -> bool {
    &&& rows.len() == taken.len()
    &&& forall|m: int| 0 <= m < taken.len() ==> 0 <= #[trigger] taken[m] && taken[m] < end && rows[m] == walk[taken[m]]
    &&& forall|m: int, n: int| 0 <= m < n < taken.len() ==> #[trigger] taken[m] < #[trigger] taken[n]
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TerminalPrincipalRevocation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> revocation_id.0@ != nil(),
        out matches Ok(row) ==> row.of_cell() == cell@ && row.digest() == principal && row.id() == revocation_id.0@,
    ))]
    fn identified_by(cell: String, principal: Digest, revocation_id: UuidKey) -> Result<Self> {
        let row = Self { cell, principal, revocation_id };
        if row.unidentified() {
            return Err(unavailable("A terminal revocation requires a nonzero row identity"));
        }
        Ok(row)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !self.identified()))]
    fn unidentified(&self) -> bool {
        let zero = UuidKey([0; 16]);
        #[cfg(verus_keep_ghost)]
        proof! { assert(zero.0@ =~= nil()); }
        self.revocation_id == zero
    }

    /// Whether both state one revocation.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_row(*self, *other)))]
    fn same(&self, other: &Self) -> bool {
        let one_principal = self.principal == other.principal;
        #[cfg(verus_keep_ghost)]
        proof! { if one_principal { assert(self.principal@ =~= other.principal@); } }
        one_principal && self.cell == other.cell && self.revocation_id == other.revocation_id
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.of_cell()))]
    pub fn cell(&self) -> &str { self.cell.as_str() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.digest()))]
    pub fn principal(&self) -> Digest { self.principal }
}

/// The id as the callers name it. A [`Uuid`] and its 16 bytes are one value, and it is nil where all of them are zero.
impl TerminalPrincipalRevocation {
    pub fn new(cell: String, principal: Digest, revocation_id: Uuid) -> Result<Self> {
        Self::identified_by(cell, principal, UuidKey::from(revocation_id))
    }

    pub fn revocation_id(&self) -> Uuid { Uuid::from_bytes(self.revocation_id.0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PrincipalRevocations {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.stands(), out.cell_text() == cell@, out.held() == Map::<Digest, TerminalPrincipalRevocation>::empty(),
    ))]
    pub fn empty(cell: String) -> Self {
        Self { cell, rows: BTreeMap::new() }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.cell_text()))]
    pub fn cell(&self) -> &str { self.cell.as_str() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.held().is_empty()))]
    pub fn is_empty(&self) -> bool { self.rows.is_empty() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.stands() ==> match out {
            Some(row) => self.held().contains_key(*principal) && *row == self.held()[*principal],
            None => !self.held().contains_key(*principal),
        },
    ))]
    pub fn get(&self, principal: &Digest) -> Option<&TerminalPrincipalRevocation> {
        #[cfg(verus_keep_ghost)]
        proof! { arrays_are_ordered::<32>(); }
        self.rows.get(principal)
    }

    /// A complete observation covers an accepted snapshot when every accepted row is unchanged.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.stands(), accepted.stands(),
        ensures out <==> self.cell_text() == accepted.cell_text()
            && forall|p: Digest| #[trigger] accepted.held().contains_key(p) ==> self.has(accepted.held()[p]),
    ))]
    pub fn covers(&self, accepted: &Self) -> bool {
        let one_cell = self.cell == accepted.cell;
        if !one_cell { return false; }
        #[cfg(verus_keep_ghost)]
        proof! {
            arrays_are_ordered::<32>();
            axiom_key_obeys_cmp_spec_meaning::<Digest>();
        }
        let mut left = accepted.rows.values();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost walk = IteratorSpec::remaining(&left);
            let ghost mut i: int = 0;
        }
        #[cfg(verus_keep_ghost)]
        proof! { a_walk_lists_every_row(accepted.rows@, walk); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.stands(), accepted.stands(), self.cell@ == accepted.cell@,
                listed(accepted.rows@, walk), 0 <= i <= walk.len(),
                IteratorSpec::remaining(&left) == walk.skip(i), IteratorSpec::decrease(&left) is Some,
                forall|j: int| 0 <= j < i ==> self.has(*(#[trigger] walk[j])),
            decreases IteratorSpec::decrease(&left)->Some_0,
        ))]
        loop {
            let Some(row) = left.next() else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(i == walk.len());
                    assert forall|p: Digest| #[trigger] accepted.held().contains_key(p) implies self.has(accepted.held()[p]) by {
                        let j = choose|j: int| 0 <= j < walk.len() && (#[trigger] walk[j]).digest() == p;
                        assert(self.has(*walk[j]));
                    }
                }
                return true;
            };
            #[cfg(verus_keep_ghost)]
            proof! { assert(row == walk[i] && walk.skip(i).drop_first() =~= walk.skip(i + 1)); }
            let known = match self.get(&row.principal) {
                Some(known) => known.same(row),
                None => false,
            };
            if !known {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(accepted.held().contains_key(row.digest()));
                    assert(!self.has(accepted.held()[row.digest()]));
                }
                return false;
            }
            #[cfg(verus_keep_ghost)]
            proof! { i = i + 1; }
        }
    }

    /// Takes `row`. A row that is held stays as it is, whatever comes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).stands(),
        ensures
            final(self).stands(), final(self).cell_text() == old(self).cell_text(),
            forall|p: Digest| #[trigger] old(self).held().contains_key(p) ==>
                final(self).held().contains_key(p) && final(self).held()[p] == old(self).held()[p],
            forall|p: Digest| #[trigger] final(self).held().contains_key(p) ==>
                old(self).held().contains_key(p) || (out is Ok && p == row.digest()),
            out is Ok <==> row.of_cell() == old(self).cell_text() && row.identified()
                && (old(self).held().contains_key(row.digest()) ==> old(self).has(row)),
            out is Ok ==> final(self).has(row),
    ))]
    pub fn observe(&mut self, row: TerminalPrincipalRevocation) -> Result<()> {
        let one_cell = row.cell == self.cell;
        if !one_cell || row.unidentified() {
            return Err(unavailable("The terminal revocation does not belong to this cell"));
        }
        if let Some(known) = self.get(&row.principal) {
            return if known.same(&row) { Ok(()) } else { Err(unavailable("Conflicting identities for a terminal revocation")) };
        }
        #[cfg(verus_keep_ghost)]
        proof! { arrays_are_ordered::<32>(); }
        self.rows.insert(row.principal, row);
        Ok(())
    }

    /// Return all new facts in canonical principal order. The observation can
    /// overlap an ingestion that already advanced this predecessor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.stands(), observed.stands(),
        ensures
            out is Ok <==> self.cell_text() == observed.cell_text() && !self.contradicts(*observed),
            out matches Ok(new) ==> {
                &&& in_order(new@)
                &&& forall|m: int| 0 <= m < new@.len() ==> observed.held().contains_key((#[trigger] new@[m]).digest())
                    && observed.held()[new@[m].digest()] == *new@[m] && !self.held().contains_key(new@[m].digest())
                &&& forall|p: Digest| #[trigger] observed.held().contains_key(p) && !self.held().contains_key(p) ==>
                    exists|m: int| 0 <= m < new@.len() && (#[trigger] new@[m]).digest() == p
            },
    ))]
    pub fn delta<'a>(&self, observed: &'a Self) -> Result<Vec<&'a TerminalPrincipalRevocation>> {
        let one_cell = self.cell == observed.cell;
        if !one_cell {
            return Err(unavailable("A terminal revocation observation belongs to another cell"));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            arrays_are_ordered::<32>();
            axiom_key_obeys_cmp_spec_meaning::<Digest>();
        }
        let mut new_rows: Vec<&'a TerminalPrincipalRevocation> = Vec::new();
        let mut left = observed.rows.values();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost walk = IteratorSpec::remaining(&left);
            let ghost mut i: int = 0;
            let ghost mut taken: Seq<int> = Seq::empty();
        }
        #[cfg(verus_keep_ghost)]
        proof! { a_walk_lists_every_row(observed.rows@, walk); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.stands(), observed.stands(), self.cell@ == observed.cell@,
                listed(observed.rows@, walk), 0 <= i <= walk.len(),
                IteratorSpec::remaining(&left) == walk.skip(i), IteratorSpec::decrease(&left) is Some,
                picked(new_rows@, walk, taken, i),
                forall|m: int| 0 <= m < new_rows@.len() ==> !self.held().contains_key((#[trigger] new_rows@[m]).digest()),
                forall|j: int| 0 <= j < i ==> #[trigger] accounted(*self, walk, taken, j),
            decreases IteratorSpec::decrease(&left)->Some_0,
        ))]
        loop {
            let Some(row) = left.next() else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(i == walk.len());
                    assert forall|p: Digest| #[trigger] observed.held().contains_key(p) implies self.has(observed.held()[p])
                        || (!self.held().contains_key(p) && exists|m: int| 0 <= m < new_rows@.len() && (#[trigger] new_rows@[m]).digest() == p) by {
                        let j = choose|j: int| 0 <= j < walk.len() && (#[trigger] walk[j]).digest() == p;
                        assert(accounted(*self, walk, taken, j));
                        if !self.has(*walk[j]) {
                            let m = choose|m: int| 0 <= m < taken.len() && #[trigger] taken[m] == j;
                            assert(new_rows@[m] == walk[taken[m]]);
                        }
                    }
                    assert forall|m: int, n: int| 0 <= m < n < new_rows@.len() implies
                        byte_order((#[trigger] new_rows@[m]).digest()@, (#[trigger] new_rows@[n]).digest()@) == Ordering::Less by {
                        assert(taken[m] < taken[n]);
                        assert(new_rows@[m] == walk[taken[m]] && new_rows@[n] == walk[taken[n]]);
                    }
                    assert forall|m: int| 0 <= m < new_rows@.len() implies
                        observed.held().contains_key((#[trigger] new_rows@[m]).digest())
                            && observed.held()[new_rows@[m].digest()] == *new_rows@[m] by {
                        assert(new_rows@[m] == walk[taken[m]]);
                    }
                }
                return Ok(new_rows);
            };
            #[cfg(verus_keep_ghost)]
            proof! { assert(row == walk[i] && walk.skip(i).drop_first() =~= walk.skip(i + 1)); }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost was = taken; }
            match self.get(&row.principal) {
                None => {
                    new_rows.push(row);
                    #[cfg(verus_keep_ghost)]
                    proof! { taken = taken.push(i); }
                }
                Some(known) => if !known.same(row) {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(observed.held().contains_key(row.digest()) && self.held().contains_key(row.digest())); }
                    return Err(unavailable("Conflicting identities for a terminal revocation"));
                },
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|j: int| 0 <= j < i + 1 implies #[trigger] accounted(*self, walk, taken, j) by {
                    if j < i {
                        assert(accounted(*self, walk, was, j));
                        if !self.has(*walk[j]) {
                            let m = choose|m: int| 0 <= m < was.len() && #[trigger] was[m] == j;
                            assert(taken[m] == j);
                        }
                    } else if !self.has(*walk[i]) {
                        assert(taken[was.len() as int] == i);
                    }
                }
                i = i + 1;
            }
        }
    }
}

impl PrincipalRevocations {
    /// The rows in canonical principal order.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = &TerminalPrincipalRevocation> {
        self.rows.values()
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.message is Some))]
fn unavailable(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(principal: u8, id: u128) -> TerminalPrincipalRevocation {
        TerminalPrincipalRevocation::new("cell-one".into(), [principal; 32], Uuid::from_u128(id)).unwrap()
    }

    #[test]
    fn revocation_delta_uses_the_deciding_predecessor_and_keeps_canonical_order() {
        let mut predecessor = PrincipalRevocations::empty("cell-one".into());
        predecessor.observe(row(3, 3)).unwrap();
        predecessor.observe(row(2, 2)).unwrap();
        let mut observed = PrincipalRevocations::empty("cell-one".into());
        observed.observe(row(4, 4)).unwrap();
        observed.observe(row(2, 2)).unwrap();
        observed.observe(row(1, 1)).unwrap();
        let delta = predecessor.delta(&observed).unwrap();
        assert_eq!(delta, [&row(1, 1), &row(4, 4)]);
        for new_row in delta { predecessor.observe(new_row.clone()).unwrap(); }
        assert_eq!(predecessor.get(&[3; 32]), Some(&row(3, 3)));
        assert!(predecessor.delta(&observed).unwrap().is_empty());
    }

    #[test]
    fn conflicting_or_foreign_terminal_revocations_cannot_change_the_fold() {
        let mut predecessor = PrincipalRevocations::empty("cell-one".into());
        predecessor.observe(row(2, 2)).unwrap();
        let mut observed = PrincipalRevocations::empty("cell-one".into());
        observed.observe(row(1, 1)).unwrap();
        observed.observe(row(2, 3)).unwrap();
        assert!(predecessor.delta(&observed).is_err());
        assert!(predecessor.observe(row(2, 3)).is_err());
        let foreign = PrincipalRevocations::empty("cell-two".into());
        assert!(predecessor.delta(&foreign).is_err());
        assert!(predecessor.get(&[1; 32]).is_none());
        assert_eq!(predecessor.get(&[2; 32]), Some(&row(2, 2)));
    }

    #[test]
    fn a_row_is_stored_with_its_id_as_a_uuid_and_a_nil_id_is_refused() {
        let stored = serde_json::to_value(row(1, 73)).unwrap();
        assert_eq!(stored["revocation_id"], "00000000-0000-0000-0000-000000000049");
        assert_eq!(serde_json::from_value::<TerminalPrincipalRevocation>(stored.clone()).unwrap(), row(1, 73));
        assert_eq!(row(1, 73).revocation_id(), Uuid::from_u128(73));
        assert!(TerminalPrincipalRevocation::new("cell-one".into(), [1; 32], Uuid::nil()).is_err());
        let mut nil = stored;
        nil["revocation_id"] = Uuid::nil().to_string().into();
        let read = serde_json::from_value::<TerminalPrincipalRevocation>(nil).unwrap();
        assert!(PrincipalRevocations::empty("cell-one".into()).observe(read).is_err());
    }
}
