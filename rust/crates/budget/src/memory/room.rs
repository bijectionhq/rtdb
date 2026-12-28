//! How many entries of a container its reservation pays for.
//!
//! A [`Room`] says it before the entries come: [`Room::make`] claims by the bound of the container's kind
//! (`rtdb_storage_encoding::container_bytes`) and counts the entries as paid only when the claim was admitted. The containers of
//! `crate::paid` insert only within their room, so what they hold is at most what is paid for.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::container_bytes::{self, Claim};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::held::{Account, Held};

/// The kind of a container and the bytes of one of its entries.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Kind {
    Vector(usize),
    HashTable(usize),
    OrderedTree(usize),
}

/// Why no room was made.
pub(crate) enum Short<R> {
    Refused(R),
    /// No count holds the bytes.
    TooLarge,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Kind {
    /// The stated bound for `entries` of this kind.
    pub open spec fn bound(self, entries: int) -> int {
        match self {
            Kind::Vector(entry) => container_bytes::vector_bound(entries, entry as int),
            Kind::HashTable(entry) => container_bytes::hash_table_bound(entries, entry as int),
            Kind::OrderedTree(entry) => container_bytes::ordered_tree_bound(entries, entry as int),
        }
    }
}

/// Whether `held` pays for every number of entries up to `entries`.
pub open spec fn pays(held: Held, kind: Kind, entries: int) -> bool {
    forall|n: int| 0 <= n <= entries ==> held.spec_bytes() >= #[trigger] kind.bound(n)
}

impl Room {
    pub closed spec fn spec_entries(self) -> usize { self.entries }
}

}

/// The entries that are paid for.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Room { entries: usize }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kind {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(claim) ==> claim.entries >= entries
            && forall|n: int| 0 <= n <= claim.entries ==> claim.bytes >= #[trigger] self.bound(n),
    ))]
    fn claim(self, entries: usize) -> Option<Claim> {
        match self {
            Kind::Vector(entry) => {
                let claim = container_bytes::vector(entries, entry);
                #[cfg(verus_keep_ghost)]
                proof! {
                    if let Some(all) = claim {
                        assert forall|n: int| 0 <= n <= all.entries implies all.bytes >= #[trigger] self.bound(n) by {
                            assert(n * entry <= entries * entry) by (nonlinear_arith) requires n <= entries, 0 <= entry;
                        }
                    }
                }
                claim
            }
            Kind::HashTable(entry) => container_bytes::hash_table(entries, entry),
            Kind::OrderedTree(entry) => container_bytes::ordered_tree(entries, entry),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Room {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.spec_entries() == 0))]
    pub(crate) fn none() -> Self { Self { entries: 0 } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.spec_entries()))]
    pub(crate) fn entries(&self) -> usize { self.entries }

    /// Pays for at least `entries`, with `beside` more for a buffer that the entries still move from. Asks the account
    /// only where `entries` pass the room there is.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(account).consistent() ==> (old(account).stands() && old(account).taken() == old(held).spec_bytes()),
        ensures
            final(account).consistent() ==> old(account).consistent() && final(account).stands()
                && final(account).taken() == final(held).spec_bytes(),
            final(account).most() == old(account).most(),
            final(account).consistent() && old(account).taken() <= old(account).most() ==> final(account).taken() <= final(account).most(),
            pays(*old(held), kind, old(self).spec_entries() as int) ==> pays(*final(held), kind, final(self).spec_entries() as int),
            out is Ok ==> final(self).spec_entries() >= entries,
            entries <= old(self).spec_entries() ==> {
                &&& out is Ok
                &&& final(self).spec_entries() == old(self).spec_entries()
                &&& final(held).spec_bytes() == old(held).spec_bytes()
            },
            out is Ok && entries > old(self).spec_entries() ==> {
                forall|n: int| 0 <= n <= final(self).spec_entries() ==>
                    final(held).spec_bytes() >= (#[trigger] kind.bound(n)) + beside
            },
            out is Err ==> final(self).spec_entries() == old(self).spec_entries() && final(held).spec_bytes() == old(held).spec_bytes(),
    ))]
    pub(crate) fn make<R, A: Account<R>>(
        &mut self, entries: usize, beside: usize, kind: Kind, held: &mut Held, account: &mut A,
    ) -> Result<(), Short<R>> {
        if entries <= self.entries { return Ok(()); }
        let claim = match kind.claim(entries) { Some(claim) => claim, None => return Err(Short::TooLarge) };
        let bytes = match claim.bytes.checked_add(beside) { Some(bytes) => bytes, None => return Err(Short::TooLarge) };
        match held.cover(bytes, account) {
            Ok(()) => {
                self.entries = claim.entries;
                Ok(())
            }
            Err(refusal) => Err(Short::Refused(refusal)),
        }
    }

    /// Gives back what the room for `entries` does not need, and has room for at least those.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(account).consistent() ==> (old(account).stands() && old(account).taken() == old(held).spec_bytes()),
        ensures
            final(account).consistent() ==> old(account).consistent() && final(account).stands()
                && final(account).taken() == final(held).spec_bytes(),
            final(account).most() == old(account).most(),
            pays(*old(held), kind, old(self).spec_entries() as int) ==> pays(*final(held), kind, final(self).spec_entries() as int),
            final(self).spec_entries() <= old(self).spec_entries(),
            entries <= old(self).spec_entries() ==> final(self).spec_entries() >= entries,
    ))]
    pub(crate) fn trim<R, A: Account<R>>(&mut self, entries: usize, kind: Kind, held: &mut Held, account: &mut A) {
        if entries > self.entries { return; }
        if let Some(claim) = kind.claim(entries) {
            if claim.entries < self.entries { self.entries = claim.entries; }
            held.keep(claim.bytes, account);
        }
    }
}

/// The capacity that a full container asks for: twice what it has, at least `fewest` and at least `needed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= needed, out >= fewest, out >= held,
    held * 2 <= usize::MAX ==> out >= held * 2,
    out == needed || out == fewest ||
        (out == if held * 2 <= usize::MAX { held * 2 } else { held as int }),
))]
pub(crate) fn grown(held: usize, needed: usize, fewest: usize) -> usize {
    let more = match held.checked_mul(2) { Some(more) => more, None => held };
    let more = if more < fewest { fewest } else { more };
    if more < needed { needed } else { more }
}
