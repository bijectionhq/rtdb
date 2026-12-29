//! Whether anything a head can open still needs its caps, over the coordinates of its files and archived manifests.
//!
//! `verification/verus/cap_settlement` mounts this file. Its law is `RTDB.System.Compose.CapSettlement`: dropping the
//! caps changes no read of a run that needs none of them (`settled_run`, `settled_manifest`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Something a head opens: a file of its catalog, or a manifest of its cold archive.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Held {
    /// The coordinate a cap compares. A manifest gives the highest of its runs.
    pub capped_at: u64,
    /// Whether it is the parent's.
    pub inherited: bool,
}

/// Leave to drop every cap of one head, and its birth edge. [`decide`] alone forms one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Settled {
    at: u64,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Settlement {
    /// The head has no cap and no unsettled birth edge.
    Free,
    /// Something is still read under a cap, or is still the parent's.
    Waiting,
    Settled(Settled),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The cap reaches a run of this coordinate.
// lean-link: cap_settlement = RTDB.System.Compose.CapSettlement.reachedBy
pub open spec fn reached(capped_at: nat, cap: Option<nat>) -> bool {
    match cap { Some(marker) => capped_at <= marker, None => false }
}

/// A run of this coordinate still needs the highest cap or the birth edge.
// lean-link: cap_settlement = RTDB.System.Compose.CapSettlement.needsCap
pub open spec fn needs_spec(capped_at: nat, inherited: bool, cap: Option<nat>, edged: bool) -> bool {
    reached(capped_at, cap) || (edged && inherited)
}

/// Offloading a run would hold a cap or keep the edge open at the inherited cut.
// lean-link: cap_settlement = RTDB.System.Compose.CapSettlement.archiveWaits
pub open spec fn archive_waits_spec(through: nat, birth: Option<nat>, cap: Option<nat>, edged: bool) -> bool {
    reached(through, cap) || (edged && reached(through, birth))
}

pub open spec fn natural(at: Option<u64>) -> Option<nat> {
    match at { Some(at) => Some(at as nat), None => None }
}

/// `top` is the highest of the first `upto` caps, and is absent only when there are none.
pub open spec fn highest(top: Option<u64>, caps: Seq<u64>, upto: int) -> bool {
    match top {
        None => upto == 0,
        Some(top) => (exists|i: int| 0 <= i < upto && #[trigger] caps[i] == top)
            && forall|i: int| 0 <= i < upto ==> (#[trigger] caps[i]) <= top,
    }
}

impl Held {
    pub open spec fn waits(self, cap: Option<u64>, edge: Option<u64>) -> bool {
        needs_spec(self.capped_at as nat, self.inherited, natural(cap), edge is Some)
    }
}

/// None of the first `upto` needs a cap or the edge.
pub open spec fn clear(held: Seq<Held>, upto: int, cap: Option<u64>, edge: Option<u64>) -> bool {
    forall|i: int| 0 <= i < upto ==> !(#[trigger] held[i]).waits(cap, edge)
}

impl Settled {
    pub closed spec fn marker(self) -> u64 { self.at }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Settled {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.marker()))]
    pub fn at(&self) -> u64 { self.at }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Held {
    /// Archived runs and manifests belong to the parent through the inherited cut, inclusively.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.capped_at == through,
        out.inherited == match birth { Some(at) => through <= at, None => false },
    ))]
    pub(super) fn archived(through: u64, birth: Option<u64>) -> Self {
        let inherited = match birth { Some(at) => through <= at, None => false };
        Self { capped_at: through, inherited }
    }

    /// Catalog files keep their admission coordinate even when their cap coordinate is older.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.capped_at == capped_at,
        out.inherited == (admitted == 0),
    ))]
    pub(super) fn file(capped_at: u64, admitted: u64) -> Self {
        Self { capped_at, inherited: admitted == 0 }
    }

    /// Whether this still needs the highest cap or the birth edge.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.waits(cap, edge)))]
    pub fn waits_for(self, cap: Option<u64>, edge: Option<u64>) -> bool {
        let reached = match cap { Some(marker) => self.capped_at <= marker, None => false };
        reached || (edge.is_some() && self.inherited)
    }
}

/// The candidate is the same run that settlement would inspect after offload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == archive_waits_spec(through as nat, natural(birth), natural(cap), edge is Some),
))]
pub(super) fn archive_waits(through: u64, birth: Option<u64>, cap: Option<u64>, edge: Option<u64>) -> bool {
    Held::archived(through, birth).waits_for(cap, edge)
}

/// Delay only an offload that would newly prevent settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(blocked, ()),
    ensures
        !archive_waits_spec(through as nat, natural(birth), natural(cap), edge is Some) ==> !out,
        archive_waits_spec(through as nat, natural(birth), natural(cap), edge is Some)
            ==> call_ensures(blocked, (), !out),
))]
pub(super) fn defer_offload<Blocked: FnOnce() -> bool>(
    through: u64, birth: Option<u64>, cap: Option<u64>, edge: Option<u64>, blocked: Blocked,
) -> bool {
    if archive_waits(through, birth, cap, edge) { !blocked() } else { false }
}

/// Only a head with neither a cap nor an edge can skip loading the catalog.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if caps@.len() == 0 && edge is None { Some(Settlement::Free) } else { None },
))]
pub(super) fn without_catalog(caps: &[u64], edge: Option<u64>) -> Option<Settlement> {
    if caps.is_empty() && edge.is_none() { Some(Settlement::Free) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures highest(out, caps@, caps@.len() as int)))]
pub fn top(caps: &[u64]) -> Option<u64> {
    let mut top: Option<u64> = None;
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= caps@.len(), highest(top, caps@, i as int),
        decreases caps@.len() - i,
    ))]
    while i < caps.len() {
        let cap = caps[i];
        let higher = match top { Some(top) => top < cap, None => true };
        if higher {
            top = Some(cap);
            #[cfg(verus_keep_ghost)]
            proof! { assert(caps@[i as int] == cap); }
        }
        i += 1;
    }
    top
}

/// Settles a head with these caps and birth edge over everything it can open. `held` names every file and every archived
/// manifest: one left out would lose its cap unseen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    exists|top: Option<u64>| #[trigger] highest(top, caps@, caps@.len() as int) && match out {
        Settlement::Free => top is None && edge is None,
        Settlement::Waiting => (top is Some || edge is Some) && !clear(held@, held@.len() as int, top, edge),
        Settlement::Settled(settled) => clear(held@, held@.len() as int, top, edge)
            && (top matches Some(cap) ==> cap <= settled.marker())
            && (edge matches Some(birth) ==> birth <= settled.marker())
            && (top == Some(settled.marker()) || edge == Some(settled.marker())),
    },
))]
pub fn decide(caps: &[u64], edge: Option<u64>, held: &[Held]) -> Settlement {
    let top = top(caps);
    let at = match (top, edge) {
        (None, None) => return Settlement::Free,
        (Some(cap), None) => cap,
        (None, Some(birth)) => birth,
        (Some(cap), Some(birth)) => if cap < birth { birth } else { cap },
    };
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= held@.len(),
            clear(held@, i as int, top, edge),
            highest(top, caps@, caps@.len() as int),
            top is Some || edge is Some,
        decreases held@.len() - i,
    ))]
    while i < held.len() {
        let next = held[i];
        if next.waits_for(top, edge) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(held@[i as int].waits(top, edge));
                assert(!clear(held@, held@.len() as int, top, edge));
            }
            return Settlement::Waiting;
        }
        i += 1;
    }
    Settlement::Settled(Settled { at })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn own(capped_at: u64) -> Held { Held::file(capped_at, 1) }

    #[test]
    fn offload_and_settlement_agree_at_the_inherited_cut() {
        assert_eq!(without_catalog(&[], None), Some(Settlement::Free));
        assert_eq!(without_catalog(&[], Some(0)), None);
        assert_eq!(without_catalog(&[0], None), None);
        assert_eq!(without_catalog(&[0], Some(0)), None);
        assert!(archive_waits(4, Some(4), None, Some(7)));
        assert!(!archive_waits(5, Some(4), None, Some(7)));
        assert!(!archive_waits(4, Some(4), None, None));
        assert!(archive_waits(4, None, Some(4), None));
        assert_eq!(decide(&[], Some(7), &[Held::archived(4, Some(4))]), Settlement::Waiting);
        assert_eq!(decide(&[], Some(7), &[Held::file(9, 0)]), Settlement::Waiting);
        assert_eq!(decide(&[], Some(7), &[Held::file(0, 9)]), Settlement::Settled(Settled { at: 7 }));
    }

    #[test]
    fn only_a_new_blocker_needs_to_delay_offload() {
        assert!(!defer_offload(5, Some(4), None, Some(7), || unreachable!()));
        assert!(defer_offload(4, Some(4), None, Some(7), || false));
        assert!(!defer_offload(4, Some(4), None, Some(7), || true));
        assert!(defer_offload(8, None, Some(8), None, || false));
        assert!(!defer_offload(8, None, Some(8), None, || true));
    }

    #[test]
    fn caps_wait_for_everything_at_or_below_the_highest() {
        assert_eq!(decide(&[], None, &[own(1)]), Settlement::Free);
        for caps in [[9, 5], [5, 9]] {
            assert_eq!(decide(&caps, None, &[own(12), own(9)]), Settlement::Waiting);
            assert_eq!(decide(&caps, None, &[own(12), own(10)]), Settlement::Settled(Settled { at: 9 }));
        }
    }

    #[test]
    fn a_birth_edge_waits_for_what_is_the_parents_with_or_without_a_cap() {
        let parents = Held { capped_at: 4, inherited: true };
        assert_eq!(decide(&[], Some(7), &[parents]), Settlement::Waiting);
        assert_eq!(decide(&[], Some(7), &[own(8)]), Settlement::Settled(Settled { at: 7 }));
        assert_eq!(decide(&[4], Some(7), &[own(8)]), Settlement::Settled(Settled { at: 7 }));
        assert_eq!(decide(&[9], Some(7), &[own(10)]), Settlement::Settled(Settled { at: 9 }));
    }
}
