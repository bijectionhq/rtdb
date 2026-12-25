#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: catalog_publish = RTDB.Repr.Catalog.tailAdjacent
    pub open spec fn tail_is_adjacent(flushed: nat, lower: nat, upper: nat, at: nat) -> bool {
        lower == flushed && lower < upper && upper < at
    }

    // lean-link: catalog_publish = RTDB.Repr.Catalog.eraseBetween
    pub open spec fn erase_is_between(base: nat, erase: nat, at: nat) -> bool {
        base < erase && erase < at
    }

    // lean-link: catalog_publish = RTDB.Repr.Catalog.eraseCoversInput
    pub open spec fn erase_covers_input(admitted: nat, erase: nat, witness: Option<nat>) -> bool {
        erase <= admitted || witness == Some(erase)
    }

    /// The erase is not below the record at `at`, or it follows the plan and the witness does not reach it.
    // lean-link: catalog_publish = RTDB.Repr.Catalog.eraseFollowsPlan
    pub open spec fn erase_follows_plan(base: nat, erase: nat, at: nat, witness: Option<nat>) -> bool {
        at <= erase || (base < erase && match witness {
            Some(covered) => covered < erase,
            None => true,
        })
    }

    pub open spec fn named(witness: Option<u64>) -> Option<nat> {
        match witness {
            Some(covered) => Some(covered as nat),
            None => None,
        }
    }

    /// Every argument is a version: the catalog folds each event at its record's version under the stream map, so
    /// `applying == erase` holds exactly when the erase's catalog event folds at its own transaction record.
    // lean-link: catalog_publish = RTDB.Repr.Catalog.Bounded.acceptsErasePosition
    pub open spec fn erase_position_matches(catalog: nat, applying: nat, erase: nat) -> bool {
        catalog <= applying && applying == erase
    }

    /// The split-stream form (engine audit A40), for a catalog folding at log positions: the catalog's folded
    /// position and the applying record are log positions, and `erase_lsn` is the erase's record, `stream.lsn(erase)`.
    // lean-link: catalog_publish = RTDB.Repr.Catalog.Bounded.acceptsErasePositionSplit
    pub open spec fn erase_position_matches_split(catalog_folded: nat, applying: nat, erase_lsn: nat) -> bool {
        catalog_folded <= applying && applying == erase_lsn
    }

    // lean-link: catalog_publish = RTDB.Repr.Catalog.canCloseBelow
    pub open spec fn lower_set_can_close(bound: nat, floor: nat, flushed: nat) -> bool {
        bound <= floor && bound <= flushed
    }

    // lean-link: catalog_publish = RTDB.Reclaim.Life.contains
    pub open spec fn life_contains(open: nat, close: Option<nat>, cut: nat) -> bool {
        open <= cut && match close {
            Some(at) => cut < at,
            None => true,
        }
    }

    // lean-link: catalog_publish = RTDB.Repr.Catalog.heldInput
    pub open spec fn held_input(live: bool, covers_base: bool) -> bool {
        live && covers_base
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tail_is_adjacent(flushed as nat, lower as nat, upper as nat, at as nat),
))]
pub fn attaches_tail(flushed: u64, lower: u64, upper: u64, at: u64) -> bool {
    lower == flushed && lower < upper && upper < at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (erase_is_between(base as nat, erase as nat, at as nat)
        && (absorbed is None || absorbed->Some_0 < erase)),
))]
fn erase_since_plan(base: u64, erase: u64, at: u64, absorbed: Option<u64>) -> bool {
    base < erase
        && erase < at
        && match absorbed {
            Some(covered) => covered < erase,
            None => true,
        }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == erase_covers_input(admitted as nat, erase as nat, match witness {
        Some(covered) => Some(covered as nat),
        None => None,
    }),
))]
fn erase_witness_covers_input(admitted: u64, erase: u64, witness: Option<u64>) -> bool {
    erase <= admitted || witness == Some(erase)
}

/// How the latest erase of a table stands to a publication that read the table's rows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EraseStanding {
    /// The rows were read with the erase masked.
    Masked,
    /// The erase came after the rows were read.
    FollowsPlan,
    /// The input at this index is older than the erase, and the publication does not say that it masked it.
    Taints(usize),
}

/// The standing of `erase` to a publication at `at` that was planned at `base` over inputs admitted at `admitted`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is FollowsPlan <==> erase_follows_plan(base as nat, erase as nat, at as nat, named(witness)),
        out is Masked ==> forall|i: int| 0 <= i < admitted@.len()
            ==> erase_covers_input(#[trigger] admitted@[i] as nat, erase as nat, named(witness)),
        out matches EraseStanding::Taints(first) ==> {
            &&& first < admitted@.len()
            &&& !erase_covers_input(admitted@[first as int] as nat, erase as nat, named(witness))
            &&& forall|i: int| 0 <= i < first
                ==> erase_covers_input(#[trigger] admitted@[i] as nat, erase as nat, named(witness))
        },
))]
pub fn erase_standing(base: u64, erase: u64, at: u64, witness: Option<u64>, admitted: &[u64]) -> EraseStanding {
    if at <= erase || erase_since_plan(base, erase, at, witness) { return EraseStanding::FollowsPlan; }
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= admitted@.len(),
            !erase_follows_plan(base as nat, erase as nat, at as nat, named(witness)),
            forall|i: int| 0 <= i < next
                ==> erase_covers_input(#[trigger] admitted@[i] as nat, erase as nat, named(witness)),
        decreases admitted@.len() - next,
    ))]
    while next < admitted.len() {
        if !erase_witness_covers_input(admitted[next], erase, witness) { return EraseStanding::Taints(next); }
        next += 1;
    }
    EraseStanding::Masked
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == erase_position_matches(catalog as nat, applying as nat, erase as nat),
))]
pub fn accepts_erase_position(catalog: u64, applying: u64, erase: u64) -> bool {
    catalog <= applying && applying == erase
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lower_set_can_close(bound as nat, floor as nat, flushed as nat),
))]
pub fn can_close_below(bound: u64, floor: u64, flushed: u64) -> bool {
    bound <= floor && bound <= flushed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == life_contains(open as nat, match close { Some(at) => Some(at as nat), None => None }, cut as nat),
))]
pub fn covers_cut(open: u64, close: Option<u64>, cut: u64) -> bool {
    open <= cut
        && match close {
            Some(closed) => cut < closed,
            None => true,
        }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == held_input(live, covers_base),
))]
pub fn input_available(live: bool, covers_base: bool) -> bool {
    live && covers_base
}
