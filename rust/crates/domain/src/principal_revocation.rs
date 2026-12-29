//! Cell-scoped terminal facts shared by Control observations and ordered admission.
//!
//! A row that is held stays as it is: [`RevocationRows::take`] adds the row of a principal without one, and refuses another
//! row of a principal that has one. The snapshot of Control and the ordered fold of a database both take their rows by it.
//!
//! A row that cannot be read makes the snapshot unavailable, and nobody is admitted from it. It does not count as a
//! revocation, because nobody knows what it says.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use rtdb_storage_encoding::hash::Digest;
use rtdb_storage_encoding::identity_order::UuidKey;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use {
    rtdb_value::error::{Anomaly, Kind, Result, UnavailableKind},
    serde::{Deserialize, Serialize},
    uuid::Uuid,
};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::byte_order_keys::{arrays_are_ordered, byte_order, byte_strings_compare_lexicographically};
#[cfg(verus_keep_ghost)]
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "principal_revocation/revocation_step.rs"]
mod revocation_step;
use revocation_step::News;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TerminalPrincipalRevocation {
    cell: String,
    principal: Digest,
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(with = "stored_id"))]
    revocation_id: UuidKey,
}

/// A row is stored with its id as a [`Uuid`].
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
mod stored_id {
    use rtdb_storage_encoding::identity_order::UuidKey;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use uuid::Uuid;

    pub(super) fn serialize<S: Serializer>(id: &UuidKey, serializer: S) -> Result<S::Ok, S::Error> {
        Uuid::from_bytes(id.0).serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<UuidKey, D::Error> {
        Uuid::deserialize(deserializer).map(UuidKey::from)
    }
}

/// The terminal revocations by principal, each with what its owner keeps beside it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RevocationRows<At> {
    rows: BTreeMap<Digest, (TerminalPrincipalRevocation, At)>,
}

/// What became of a row.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Taken {
    /// It is held, now or from before.
    Held,
    /// It is of another cell or has no id.
    Foreign,
    /// Its principal has another row.
    Conflicting,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
enum DeltaRefusal {
    Foreign,
    Conflicting,
}

/// A passive fold. A Control snapshot builds one from verified rows; a database
/// builds one from authenticated log sections at its own predecessor.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PrincipalRevocations {
    cell: String,
    rows: RevocationRows<()>,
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

impl<At> RevocationRows<At> {
    /// `p` has a row.
    pub closed spec fn holds(self, p: Digest) -> bool { self.rows@.contains_key(p) }

    pub closed spec fn row(self, p: Digest) -> TerminalPrincipalRevocation { self.rows@[p].0 }

    /// What is kept beside the row of `p`.
    pub closed spec fn at(self, p: Digest) -> At { self.rows@[p].1 }

    /// Each row stands under its own principal and has an id.
    pub closed spec fn stands(self) -> bool {
        &&& btree_map_inv(&self.rows)
        &&& forall|p: Digest| #[trigger] self.rows@.contains_key(p) ==> self.rows@[p].0.digest() == p && self.rows@[p].0.identified()
    }

    /// Every row is of `cell`.
    pub open spec fn of_one(self, cell: Seq<char>) -> bool {
        forall|p: Digest| #[trigger] self.holds(p) ==> self.row(p).of_cell() == cell
    }

    /// `row` is held, and as it is.
    pub open spec fn has(self, row: TerminalPrincipalRevocation) -> bool {
        self.holds(row.digest()) && one_row(self.row(row.digest()), row)
    }
}

impl PrincipalRevocations {
    pub closed spec fn cell_text(self) -> Seq<char> { self.cell@ }

    /// The row of each principal that has one.
    pub closed spec fn held(self) -> RevocationRows<()> { self.rows }

    /// Each row stands under its own principal, is of this cell and has an id.
    pub open spec fn stands(self) -> bool { self.held().stands() && self.held().of_one(self.cell_text()) }

    /// An accepted observation can be replaced only by one retaining all of its rows.
    pub open spec fn covers_rows(self, accepted: Self) -> bool {
        self.cell_text() == accepted.cell_text()
            && forall|p: Digest| #[trigger] accepted.held().holds(p) ==> self.held().has(accepted.held().row(p))
    }

    /// Exactly the observed rows missing from this predecessor, in principal order.
    pub open spec fn lists_delta(self, observed: Self, new: Seq<&TerminalPrincipalRevocation>) -> bool {
        &&& in_order(new)
        &&& (new.len() == 0 <==> self.covers_rows(observed))
        &&& forall|m: int| 0 <= m < new.len() ==> observed.held().holds((#[trigger] new[m]).digest())
            && observed.held().row(new[m].digest()) == *new[m] && !self.held().holds(new[m].digest())
        &&& forall|p: Digest| #[trigger] observed.held().holds(p) && !self.held().holds(p) ==>
            exists|m: int| 0 <= m < new.len() && (#[trigger] new[m]).digest() == p
    }

    /// `other` holds another row of a principal that has one here.
    pub open spec fn contradicts(self, other: Self) -> bool {
        exists|p: Digest| #[trigger] other.held().holds(p) && self.held().holds(p) && !one_row(self.held().row(p), other.held().row(p))
    }
}

/// `walk` gives the entries of `held` in the order of `keys`.
spec fn walked<At>(held: RevocationRows<At>, walk: Seq<&(TerminalPrincipalRevocation, At)>, keys: Seq<Digest>) -> bool {
    &&& keys.to_set() == held.rows@.dom()
    &&& keys.len() == walk.len()
    &&& forall|i: int| 0 <= i < walk.len() ==> *(#[trigger] walk[i]) == held.rows@[keys[i]]
}

/// `walk` is every entry of `held`, once and in the order of the principals.
spec fn listed<At>(held: RevocationRows<At>, walk: Seq<&(TerminalPrincipalRevocation, At)>) -> bool {
    &&& forall|i: int, j: int| 0 <= i < j < walk.len() ==>
        byte_order((#[trigger] walk[i]).0.digest()@, (#[trigger] walk[j]).0.digest()@) == Ordering::Less
    &&& forall|i: int| 0 <= i < walk.len() ==>
        held.holds((#[trigger] walk[i]).0.digest()) && held.row(walk[i].0.digest()) == walk[i].0
            && held.at(walk[i].0.digest()) == walk[i].1
    &&& forall|p: Digest| #[trigger] held.holds(p) ==> exists|i: int| 0 <= i < walk.len() && (#[trigger] walk[i]).0.digest() == p
}

proof fn a_walk_lists_every_row<At>(held: RevocationRows<At>, walk: Seq<&(TerminalPrincipalRevocation, At)>)
    requires held.stands(), exists|keys: Seq<Digest>| #[trigger] increasing_seq(keys) && walked(held, walk, keys),
    ensures listed(held, walk),
{
    let keys = choose|keys: Seq<Digest>| #[trigger] increasing_seq(keys) && walked(held, walk, keys);
    arrays_are_ordered::<32>();
    byte_strings_compare_lexicographically::<32>();
    axiom_increasing_seq_meaning(keys);
    assert forall|i: int| 0 <= i < walk.len() implies
        held.holds((#[trigger] walk[i]).0.digest()) && held.row(walk[i].0.digest()) == walk[i].0
            && held.at(walk[i].0.digest()) == walk[i].1 && walk[i].0.digest() == keys[i] by {
        assert(keys.contains(keys[i]));
        assert(keys.to_set().contains(keys[i]));
        assert(held.rows@.contains_key(keys[i]));
    }
    assert forall|p: Digest| #[trigger] held.holds(p) implies
        exists|i: int| 0 <= i < walk.len() && (#[trigger] walk[i]).0.digest() == p by {
        assert(held.rows@.contains_key(p));
        assert(keys.to_set().contains(p));
        let i = choose|i: int| 0 <= i < keys.len() && keys[i] == p;
        assert(walk[i].0.digest() == p);
    }
    assert forall|i: int, j: int| 0 <= i < j < walk.len() implies
        byte_order((#[trigger] walk[i]).0.digest()@, (#[trigger] walk[j]).0.digest()@) == Ordering::Less by {
        assert(walk[i].0.digest() == keys[i] && walk[j].0.digest() == keys[j]);
        assert(vstd::std_specs::cmp::OrdSpec::cmp_spec(&keys[i], &keys[j]) is Less);
    }
}

/// The row at `j` of `walk` is held already, or is one of those `taken`.
spec fn accounted(
    known: RevocationRows<()>, walk: Seq<&(TerminalPrincipalRevocation, ())>, taken: Seq<int>, j: int,
) -> bool {
    known.has(walk[j].0) || exists|m: int| 0 <= m < taken.len() && #[trigger] taken[m] == j
}

/// `rows` are the rows of `walk` at the places `taken`, which rise and stay below `end`.
spec fn picked(
    rows: Seq<&TerminalPrincipalRevocation>, walk: Seq<&(TerminalPrincipalRevocation, ())>, taken: Seq<int>, end: int,
) -> bool {
    &&& rows.len() == taken.len()
    &&& forall|m: int| 0 <= m < taken.len() ==> 0 <= #[trigger] taken[m] && taken[m] < end && *rows[m] == walk[taken[m]].0
    &&& forall|m: int, n: int| 0 <= m < n < taken.len() ==> #[trigger] taken[m] < #[trigger] taken[n]
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TerminalPrincipalRevocation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> revocation_id.0@ != nil(),
        out matches Some(row) ==> row.of_cell() == cell@ && row.digest() == principal && row.id() == revocation_id.0@,
    ))]
    fn identified_by(cell: String, principal: Digest, revocation_id: UuidKey) -> Option<Self> {
        let row = Self { cell, principal, revocation_id };
        if row.unidentified() {
            return None;
        }
        Some(row)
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
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl TerminalPrincipalRevocation {
    pub fn new(cell: String, principal: Digest, revocation_id: Uuid) -> Result<Self> {
        Self::identified_by(cell, principal, UuidKey::from(revocation_id))
            .ok_or_else(|| unavailable("A terminal revocation requires a nonzero row identity"))
    }

    pub fn revocation_id(&self) -> Uuid { Uuid::from_bytes(self.revocation_id.0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<At: Copy> RevocationRows<At> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands(), forall|p: Digest| !(#[trigger] out.holds(p))))]
    pub fn new() -> Self { Self { rows: BTreeMap::new() } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> forall|p: Digest| !(#[trigger] self.holds(p))))]
    pub fn is_empty(&self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            if forall|p: Digest| !(#[trigger] self.holds(p)) {
                assert forall|p: Digest| !(#[trigger] self.rows@.contains_key(p)) by { assert(!self.holds(p)); }
                assert(self.rows@ =~= Map::empty());
            } else {
                let p = choose|p: Digest| #[trigger] self.holds(p);
                assert(self.rows@.contains_key(p));
            }
        }
        self.rows.is_empty()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.stands() ==> match out {
            Some(held) => self.holds(*principal) && held.0 == self.row(*principal) && held.1 == self.at(*principal),
            None => !self.holds(*principal),
        },
    ))]
    pub fn get(&self, principal: &Digest) -> Option<&(TerminalPrincipalRevocation, At)> {
        #[cfg(verus_keep_ghost)]
        proof! { arrays_are_ordered::<32>(); }
        self.rows.get(principal)
    }

    /// Takes `row` of `cell`. A row that is held stays as it is, with what is kept beside it, whatever comes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).stands(),
        ensures
            final(self).stands(),
            forall|p: Digest| #[trigger] old(self).holds(p) ==>
                final(self).holds(p) && final(self).row(p) == old(self).row(p) && final(self).at(p) == old(self).at(p),
            forall|p: Digest| #[trigger] final(self).holds(p) ==> old(self).holds(p) || (out is Held && p == row.digest()),
            out is Foreign <==> row.of_cell() != cell@ || !row.identified(),
            out is Conflicting <==> row.of_cell() == cell@ && row.identified()
                && old(self).holds(row.digest()) && !old(self).has(row),
            (out is Foreign || out is Conflicting || old(self).holds(row.digest())) ==> *final(self) == *old(self),
            out is Held ==> final(self).has(row)
                && (old(self).holds(row.digest()) ==> old(self).has(row))
                && (!old(self).holds(row.digest()) ==> final(self).row(row.digest()) == row && final(self).at(row.digest()) == at),
            old(self).of_one(cell@) ==> final(self).of_one(cell@),
    ))]
    pub fn take(&mut self, cell: &str, row: TerminalPrincipalRevocation, at: At) -> Taken {
        let one_cell = row.cell.as_str() == cell;
        if !one_cell || row.unidentified() { return Taken::Foreign; }
        if let Some(held) = self.get(&row.principal) {
            return if held.0.same(&row) { Taken::Held } else { Taken::Conflicting };
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost inserted = row; }
        #[cfg(verus_keep_ghost)]
        proof! { arrays_are_ordered::<32>(); }
        self.rows.insert(row.principal, (row, at));
        #[cfg(verus_keep_ghost)]
        proof! {
            if old(self).of_one(cell@) {
                assert forall|p: Digest| #[trigger] self.holds(p) implies self.row(p).of_cell() == cell@ by {
                    if p != inserted.digest() { assert(old(self).holds(p)); }
                }
            }
        }
        Taken::Held
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<At> RevocationRows<At> {
    /// The rows in canonical principal order, each with what is kept beside it.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = &(TerminalPrincipalRevocation, At)> {
        self.rows.values()
    }

    /// The same rows, each with `at` beside it.
    pub fn all_at<Next: Copy>(&self, at: Next) -> RevocationRows<Next> {
        RevocationRows { rows: self.rows.iter().map(|(principal, (row, _))| (*principal, (row.clone(), at))).collect() }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<At: Copy> Default for RevocationRows<At> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.stands(), forall|p: Digest| !(#[trigger] out.holds(p)),
    ))]
    fn default() -> Self { Self::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PrincipalRevocations {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.stands(), out.cell_text() == cell@, forall|p: Digest| !(#[trigger] out.held().holds(p)),
    ))]
    pub fn empty(cell: String) -> Self {
        Self { cell, rows: RevocationRows::default() }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.cell_text()))]
    pub fn cell(&self) -> &str { self.cell.as_str() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> forall|p: Digest| !(#[trigger] self.held().holds(p))))]
    pub fn is_empty(&self) -> bool {
        let empty = self.rows.is_empty();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|p: Digest| #[trigger] self.held().holds(p) == self.rows.holds(p) by {}
        }
        empty
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.stands() ==> match out {
            Some(row) => self.held().holds(*principal) && *row == self.held().row(*principal),
            None => !self.held().holds(*principal),
        },
    ))]
    pub fn get(&self, principal: &Digest) -> Option<&TerminalPrincipalRevocation> {
        match self.rows.get(principal) {
            Some(held) => Some(&held.0),
            None => None,
        }
    }

    /// A complete observation covers an accepted snapshot when every accepted row is unchanged.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.stands(), accepted.stands(),
        ensures out <==> self.covers_rows(*accepted),
    ))]
    pub fn covers(&self, accepted: &Self) -> bool {
        let one_cell = self.cell == accepted.cell;
        if !one_cell { return false; }
        #[cfg(verus_keep_ghost)]
        proof! {
            arrays_are_ordered::<32>();
            broadcast use axiom_key_obeys_cmp_spec_meaning;
        }
        let mut left = accepted.rows.rows.values();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost walk = IteratorSpec::remaining(&left);
            let ghost mut i: int = 0;
        }
        #[cfg(verus_keep_ghost)]
        proof! { a_walk_lists_every_row(accepted.rows, walk); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.stands(), accepted.stands(), self.cell@ == accepted.cell@,
                listed(accepted.rows, walk), 0 <= i <= walk.len(),
                IteratorSpec::remaining(&left) == walk.skip(i), IteratorSpec::decrease(&left) is Some,
                forall|j: int| 0 <= j < i ==> self.held().has((#[trigger] walk[j]).0),
            decreases IteratorSpec::decrease(&left)->Some_0,
        ))]
        loop {
            let Some(entry) = left.next() else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(i == walk.len());
                    assert forall|p: Digest| #[trigger] accepted.held().holds(p) implies self.held().has(accepted.held().row(p)) by {
                        let j = choose|j: int| 0 <= j < walk.len() && (#[trigger] walk[j]).0.digest() == p;
                        assert(self.held().has(walk[j].0));
                    }
                }
                return true;
            };
            #[cfg(verus_keep_ghost)]
            proof! { assert(entry == walk[i] && walk.skip(i).drop_first() =~= walk.skip(i + 1)); }
            let row = &entry.0;
            let seen = match self.get(&row.principal) {
                Some(current) => Some(current.same(row)),
                None => None,
            };
            if !matches!(revocation_step::news(seen), News::Known) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(accepted.held().holds(row.digest()));
                    assert(!self.held().has(accepted.held().row(row.digest())));
                }
                return false;
            }
            #[cfg(verus_keep_ghost)]
            proof! { i = i + 1; }
        }
    }

    #[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
    #[cfg_attr(verus_keep_ghost, verifier::rlimit(80))]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.stands(), observed.stands(),
        ensures
            out is Ok <==> self.cell_text() == observed.cell_text() && !self.contradicts(*observed),
            out matches Ok(new) ==> self.lists_delta(*observed, new@),
            (out matches Err(DeltaRefusal::Foreign)) <==> (self.cell_text() != observed.cell_text()),
            (out matches Err(DeltaRefusal::Conflicting)) <==> (self.cell_text() == observed.cell_text() && self.contradicts(*observed)),
    ))]
    fn changes<'a>(&self, observed: &'a Self) -> std::result::Result<Vec<&'a TerminalPrincipalRevocation>, DeltaRefusal> {
        let one_cell = self.cell == observed.cell;
        if !one_cell {
            return Err(DeltaRefusal::Foreign);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            arrays_are_ordered::<32>();
            broadcast use axiom_key_obeys_cmp_spec_meaning;
        }
        let mut new_rows: Vec<&'a TerminalPrincipalRevocation> = Vec::new();
        let mut left = observed.rows.rows.values();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost walk = IteratorSpec::remaining(&left);
            let ghost mut i: int = 0;
            let ghost mut taken: Seq<int> = Seq::empty();
        }
        #[cfg(verus_keep_ghost)]
        proof! { a_walk_lists_every_row(observed.rows, walk); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.stands(), observed.stands(), self.cell@ == observed.cell@,
                listed(observed.rows, walk), 0 <= i <= walk.len(),
                IteratorSpec::remaining(&left) == walk.skip(i), IteratorSpec::decrease(&left) is Some,
                picked(new_rows@, walk, taken, i),
                forall|m: int| 0 <= m < new_rows@.len() ==> !self.held().holds((#[trigger] new_rows@[m]).digest()),
                forall|j: int| 0 <= j < i ==> #[trigger] accounted(self.held(), walk, taken, j),
            decreases IteratorSpec::decrease(&left)->Some_0,
        ))]
        loop {
            let Some(entry) = left.next() else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(i == walk.len());
                    assert forall|p: Digest| #[trigger] observed.held().holds(p) implies self.held().has(observed.held().row(p))
                        || (!self.held().holds(p) && exists|m: int| 0 <= m < new_rows@.len() && (#[trigger] new_rows@[m]).digest() == p) by {
                        let j = choose|j: int| 0 <= j < walk.len() && (#[trigger] walk[j]).0.digest() == p;
                        assert(accounted(self.held(), walk, taken, j));
                        if !self.held().has(walk[j].0) {
                            let m = choose|m: int| 0 <= m < taken.len() && #[trigger] taken[m] == j;
                            assert(*new_rows@[m] == walk[taken[m]].0);
                        }
                    }
                    assert forall|m: int, n: int| 0 <= m < n < new_rows@.len() implies
                        byte_order((#[trigger] new_rows@[m]).digest()@, (#[trigger] new_rows@[n]).digest()@) == Ordering::Less by {
                        assert(taken[m] < taken[n]);
                        assert(*new_rows@[m] == walk[taken[m]].0 && *new_rows@[n] == walk[taken[n]].0);
                    }
                    assert forall|m: int| 0 <= m < new_rows@.len() implies
                        observed.held().holds((#[trigger] new_rows@[m]).digest())
                            && observed.held().row(new_rows@[m].digest()) == *new_rows@[m] by {
                        assert(*new_rows@[m] == walk[taken[m]].0);
                    }
                    if new_rows@.len() == 0 {
                        assert forall|p: Digest| #[trigger] observed.held().holds(p) implies
                            self.held().has(observed.held().row(p)) by {
                            assert(!(exists|m: int| 0 <= m < new_rows@.len() && (#[trigger] new_rows@[m]).digest() == p));
                        }
                    } else {
                        let p = new_rows@[0].digest();
                        assert(observed.held().holds(p));
                        assert(!self.held().holds(p));
                        assert(!self.held().has(observed.held().row(p)));
                    }
                }
                return Ok(new_rows);
            };
            #[cfg(verus_keep_ghost)]
            proof! { assert(entry == walk[i] && walk.skip(i).drop_first() =~= walk.skip(i + 1)); }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost was = taken; }
            let row = &entry.0;
            let known = match self.get(&row.principal) {
                Some(known) => Some(known.same(row)),
                None => None,
            };
            match revocation_step::news(known) {
                News::New => {
                    new_rows.push(row);
                    #[cfg(verus_keep_ghost)]
                    proof! { taken = taken.push(i); }
                }
                News::Known => {}
                News::Conflicting => {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(observed.held().holds(row.digest()) && self.held().holds(row.digest())); }
                    return Err(DeltaRefusal::Conflicting);
                },
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|j: int| 0 <= j < i + 1 implies #[trigger] accounted(self.held(), walk, taken, j) by {
                    if j < i {
                        assert(accounted(self.held(), walk, was, j));
                        if !self.held().has(walk[j].0) {
                            let m = choose|m: int| 0 <= m < was.len() && #[trigger] was[m] == j;
                            assert(taken[m] == j);
                        }
                    } else if !self.held().has(walk[i].0) {
                        assert(taken[was.len() as int] == i);
                    }
                }
                i = i + 1;
            }
        }
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PrincipalRevocations {
    /// Takes `row` as [`RevocationRows::take`] does.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
        requires old(self).stands(),
        ensures
            final(self).stands(), final(self).cell_text() == old(self).cell_text(),
            forall|p: Digest| #[trigger] old(self).held().holds(p) ==>
                final(self).held().holds(p) && final(self).held().row(p) == old(self).held().row(p),
            forall|p: Digest| #[trigger] final(self).held().holds(p) ==>
                old(self).held().holds(p) || (out is Ok && p == row.digest()),
            out is Ok <==> row.of_cell() == old(self).cell_text() && row.identified()
                && (old(self).held().holds(row.digest()) ==> old(self).held().has(row)),
            out is Ok ==> final(self).held().has(row),
            (out is Err || old(self).held().holds(row.digest())) ==> *final(self) == *old(self),
    ))]
    pub fn observe(&mut self, row: TerminalPrincipalRevocation) -> Result<()> {
        match self.rows.take(self.cell.as_str(), row, ()) {
            Taken::Held => Ok(()),
            Taken::Foreign => Err(unavailable("The terminal revocation does not belong to this cell")),
            Taken::Conflicting => Err(unavailable("Conflicting identities for a terminal revocation")),
        }
    }

    /// Return all new facts in canonical principal order. The observation can
    /// overlap an ingestion that already advanced this predecessor.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
        requires self.stands(), observed.stands(),
        ensures
            out is Ok <==> self.cell_text() == observed.cell_text() && !self.contradicts(*observed),
            out matches Ok(new) ==> self.lists_delta(*observed, new@),
    ))]
    pub fn delta<'a>(&self, observed: &'a Self) -> Result<Vec<&'a TerminalPrincipalRevocation>> {
        match self.changes(observed) {
            Ok(rows) => Ok(rows),
            Err(DeltaRefusal::Foreign) => Err(unavailable("A terminal revocation observation belongs to another cell")),
            Err(DeltaRefusal::Conflicting) => Err(unavailable("Conflicting identities for a terminal revocation")),
        }
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl PrincipalRevocations {
    /// The rows in canonical principal order.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = &TerminalPrincipalRevocation> {
        self.rows.rows().map(|(row, _)| row)
    }
}

/// The snapshot can't be read. It is no statement about any principal, and a later attempt may read it.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
    out.kind == Kind::Unavailable(UnavailableKind::Unavailable), out.message is Some,
))]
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
    fn replay_and_refusal_keep_the_first_receipt_until_explicit_restamping() {
        let mut rows = RevocationRows::new();
        assert_eq!(rows.take("cell-one", row(4, 17), 3u64), Taken::Held);
        assert_eq!(rows.take("cell-one", row(1, 21), 5), Taken::Held);
        let original = rows.clone();
        assert_eq!(rows.take("cell-one", row(4, 17), 7), Taken::Held);
        assert_eq!(rows, original);
        assert_eq!(rows.take("cell-one", row(1, 37), 9), Taken::Conflicting);
        assert_eq!(rows, original);
        assert_eq!(rows.take("cell-two", row(1, 37), 11), Taken::Foreign);
        assert_eq!(rows.take("cell-two", row(3, 73), 13), Taken::Foreign);
        assert_eq!(rows, original);
        let checkpoint = rows.all_at(23u32);
        assert_eq!(checkpoint.rows().cloned().collect::<Vec<_>>(), [(row(1, 21), 23), (row(4, 17), 23)]);
        assert_eq!(rows.rows().cloned().collect::<Vec<_>>(), [(row(1, 21), 5), (row(4, 17), 3)]);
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
    fn complete_coverage_composes_and_an_older_overlap_has_an_empty_delta() {
        let mut first = PrincipalRevocations::empty("cell-one".into());
        first.observe(row(3, 3)).unwrap();
        let mut middle = first.clone();
        middle.observe(row(5, 5)).unwrap();
        let mut last = middle.clone();
        last.observe(row(1, 1)).unwrap();
        assert!(middle.covers(&first) && last.covers(&middle) && last.covers(&first));
        assert!(!first.covers(&last));
        assert_eq!(first.delta(&middle).unwrap(), [&row(5, 5)]);
        assert_eq!(middle.delta(&last).unwrap(), [&row(1, 1)]);
        assert_eq!(first.delta(&last).unwrap(), [&row(1, 1), &row(5, 5)]);
        assert!(last.delta(&first).unwrap().is_empty());
        let mut changed = first.clone();
        changed.observe(row(1, 2)).unwrap();
        assert!(!last.covers(&changed));
        assert!(last.delta(&changed).is_err());
        let empty = PrincipalRevocations::empty("cell-two".into());
        assert!(!last.covers(&empty));
        assert!(last.delta(&empty).is_err());
    }

    #[test]
    fn conflicting_or_foreign_terminal_revocations_cannot_change_the_fold() {
        let mut predecessor = PrincipalRevocations::empty("cell-one".into());
        predecessor.observe(row(2, 2)).unwrap();
        let mut observed = PrincipalRevocations::empty("cell-one".into());
        observed.observe(row(1, 1)).unwrap();
        observed.observe(row(2, 3)).unwrap();
        assert!(matches!(predecessor.changes(&observed), Err(DeltaRefusal::Conflicting)));
        assert!(predecessor.delta(&observed).is_err());
        assert!(predecessor.observe(row(2, 3)).is_err());
        let foreign = PrincipalRevocations::empty("cell-two".into());
        assert!(matches!(predecessor.changes(&foreign), Err(DeltaRefusal::Foreign)));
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
