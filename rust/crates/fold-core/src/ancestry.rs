//! A foreign source contributes its prefix up to every intervening fork.
//! Edges are stored nearest first. Repeated issuer ids cannot enlarge a
//! prefix because every path to a later occurrence passes the earlier one.

#![allow(unexpected_cfgs)]

use rtdb_domain::cut_selection::on_history;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A fork ancestor, and the position through which this database id's history is the ancestor's.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Ancestor {
    pub database_id: [u8; 16],
    pub forked_at: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn path(rows: Seq<Ancestor>, id: [u8; 16], p: u64, i: int) -> bool {
    &&& 0 <= i < rows.len()
    &&& rows[i].database_id == id
    &&& forall|j: int| 0 <= j <= i ==> p <= (#[trigger] rows[j]).forked_at
}

/// Whether `p` lies at or below the fork from row `i` and every nearer fork.
pub open spec fn reaches(rows: Seq<Ancestor>, p: u64, i: int) -> bool {
    &&& 0 <= i < rows.len()
    &&& forall|j: int| 0 <= j <= i ==> p <= (#[trigger] rows[j]).forked_at
}

pub open spec fn inherited(rows: Seq<Ancestor>, id: [u8; 16], p: u64) -> bool {
    exists|i: int| #[trigger] path(rows, id, p, i)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Ancestor {
    /// Which ancestor's own line held `position` of this history: the most distant one that it reaches past no fork below
    /// it. `None` for a position of this database's own line. Verus area `position_holder`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(at) => reaches(ancestors@, position, at as int) && !reaches(ancestors@, position, at + 1),
        None => !reaches(ancestors@, position, 0),
    }))]
    pub fn holder(ancestors: &[Self], position: u64) -> Option<usize> {
        let mut passed = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                passed <= ancestors@.len(),
                forall|j: int| 0 <= j < passed ==> position <= (#[trigger] ancestors@[j]).forked_at,
            decreases ancestors@.len() - passed,
        ))]
        while passed < ancestors.len() && position <= ancestors[passed].forked_at {
            passed += 1;
        }
        if passed == 0 { None } else { Some(passed - 1) }
    }

    /// The common prefix ends at the smallest cut on the path back
    /// to this issuer. A zero cut still shares version zero.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> inherited(ancestors@, issuer, 0),
            forall|p: u64| #[trigger] inherited(ancestors@, issuer, p)
                <==> (out matches Some(bound) && p <= bound),
    ))]
    pub fn shared_through(ancestors: &[Self], issuer: [u8; 16]) -> Option<u64> {
        let mut through = u64::MAX;
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= ancestors@.len(),
                forall|j: int| 0 <= j < i ==> (#[trigger] ancestors@[j]).database_id != issuer,
                forall|j: int| 0 <= j < i ==> through <= (#[trigger] ancestors@[j]).forked_at,
                through == u64::MAX || exists|j: int| 0 <= j < i && through == (#[trigger] ancestors@[j]).forked_at,
            decreases ancestors@.len() - i,
        ))]
        while i < ancestors.len() {
            let ancestor = ancestors[i];
            through = through.min(ancestor.forked_at);
            if ancestor.database_id == issuer {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(ancestor.database_id =~= issuer);
                    assert forall|p: u64| #[trigger] inherited(ancestors@, issuer, p)
                        <==> p <= through by {
                        if p <= through {
                            assert(path(ancestors@, issuer, p, i as int));
                        } else if inherited(ancestors@, issuer, p) {
                            let end = choose|k: int| #[trigger] path(ancestors@, issuer, p, k);
                            assert(i <= end);
                            assert(exists|j: int| 0 <= j <= i && through == (#[trigger] ancestors@[j]).forked_at);
                            let cut = choose|j: int| 0 <= j <= i && through == (#[trigger] ancestors@[j]).forked_at;
                            assert(p <= ancestors@[cut].forked_at);
                        }
                    }
                }
                return Some(through);
            }
            i += 1;
        }
        None
    }

    /// Place the receipt before testing whether its position was undone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (local == issuer || inherited(ancestors@, issuer, position)),
    ))]
    pub fn contains_origin(ancestors: &[Self], local: [u8; 16], issuer: [u8; 16], position: u64) -> bool {
        let own = local == issuer;
        #[cfg(verus_keep_ghost)]
        proof! { if own { assert(local =~= issuer); } }
        let inherited = if own { None } else { Self::shared_through(ancestors, issuer) };
        on_history(own, inherited, position)
    }
    /// Whether this database holds a decision because it inherited it from the database a declared loss ended, and not
    /// because a successor decided it. `successors` are the databases that continued the lost history, this one included.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (!successors@.contains(issuer) && inherited(ancestors@, issuer, position)),
    ))]
    pub fn inherits_origin(ancestors: &[Self], successors: &[[u8; 16]], issuer: [u8; 16], position: u64) -> bool {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= successors@.len(),
                forall|j: int| 0 <= j < i ==> #[trigger] successors@[j] != issuer,
            decreases successors@.len() - i,
        ))]
        while i < successors.len() {
            let successor = successors[i];
            if successor == issuer {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(successor =~= issuer);
                    assert(successors@[i as int] == issuer);
                }
                return false;
            }
            i += 1;
        }
        on_history(false, Self::shared_through(ancestors, issuer), position)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_position_belongs_to_the_most_distant_database_that_it_reaches() {
        let at = |id, forked_at| Ancestor { database_id: [id; 16], forked_at };
        let line = [at(3, 9), at(2, 6), at(1, 7)];
        let holder = |position| Ancestor::holder(&line, position);
        assert_eq!(holder(10), None);
        assert_eq!(holder(9), Some(0));
        assert_eq!(holder(7), Some(0), "the fork at 6 took nothing of the founder above it");
        assert_eq!(holder(6), Some(2));
        assert_eq!(Ancestor::holder(&[], 1), None);
    }
}
