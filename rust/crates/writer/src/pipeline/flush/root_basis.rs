//! What a root rests on when it is published or parked on, and what a derived job's object is held by.
//!
//! `verification/verus/root_basis` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the masking mark was read for this root: it is the one of the root's database, and it answers for every erase
/// through the root's frontier. `told` is the last version that it answers for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && frontier <= told)))]
pub fn answers_for(same_database: bool, told: u64, frontier: u64) -> bool { same_database && told >= frontier }

/// Whether a claim of the writer `claimant`, which ends at `ends`, holds an object for a job of the writer `epoch` until
/// `until`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (claimant == epoch && until <= ends)))]
pub fn holds_object(claimant: u64, ends: u64, epoch: u64, until: u64) -> bool { claimant == epoch && ends >= until }

/// How a root that was built again for a cut compares with the one that the log holds for it.
#[derive(Clone, Copy)]
pub struct Again {
    pub same_object: bool,
    pub same_fold: bool,
    pub same_chain: bool,
    pub same_time: bool,
    pub same_frontier: bool,
}

/// How the newest root compares with the head.
#[derive(Clone, Copy)]
pub struct NewestImage {
    /// Its frontier reaches everything that the files of the head hold.
    pub complete: bool,
    /// It names the catalog of the head.
    pub current: bool,
}

/// The head that a writer wants to park on.
#[derive(Clone, Copy)]
pub struct ParkedHead {
    pub rows_wait: bool,
    pub times_wait: bool,
    pub cutting: bool,
    pub root: Option<NewestImage>,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ParkCheck {
    /// Something of the head lies in no file yet.
    Unflushed,
    NoRoot,
    /// The files moved past the newest root.
    Moved,
    /// A root cut now holds all of the head.
    Stands,
}

/// What a log still holds of its rolled segments.
#[derive(Clone, Copy)]
pub struct RolledLeft {
    /// The head names one.
    pub tail: bool,
    /// The record of one has no deadline yet, so its drop did not end.
    pub undated: bool,
    /// Whether the records reach without a gap up to the segment before the oldest one of this log, where there is one.
    pub tiled: Option<bool>,
}

/// What a prepared floor and trim were judged under, compared with what is in force now.
#[derive(Clone, Copy)]
pub struct Policy {
    pub same_holds: bool,
    pub same_floor: bool,
    pub same_slots: bool,
    pub same_pin: bool,
}

/// How a checkpoint compares with the seal that the record of a cut names.
#[derive(Clone, Copy)]
pub struct SealedTip {
    pub same_position: bool,
    pub same_chain: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Everything of the head lies in files.
pub open spec fn flushed(head: ParkedHead) -> bool { !head.rows_wait && !head.times_wait && !head.cutting }

pub open spec fn identical(again: Again) -> bool {
    again.same_object && again.same_fold && again.same_chain && again.same_time && again.same_frontier
}

} // verus!

/// Whether a second publication of a cut is the first one in everything that the cut decides.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == identical(again)))]
pub fn repeats(again: Again) -> bool {
    again.same_object && again.same_fold && again.same_chain && again.same_time && again.same_frontier
}

/// Whether a prepared root still belongs to the state: the cut stands at `now`, where it was `prepared`, the newest root is
/// still the one before it, and the catalog did not change.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now == prepared && same_predecessor && same_catalog)))]
pub fn still_stands(now: u64, prepared: u64, same_predecessor: bool, same_catalog: bool) -> bool {
    now == prepared && same_predecessor && same_catalog
}

/// Whether a park may cut its root now, and what stands in its way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unflushed == !flushed(head),
    out is NoRoot == (flushed(head) && head.root is None),
    out is Stands == (flushed(head) && (head.root matches Some(root) && root.complete && root.current)),
))]
pub fn park_check(head: ParkedHead) -> ParkCheck {
    if head.rows_wait || head.times_wait || head.cutting { return ParkCheck::Unflushed; }
    match head.root {
        None => ParkCheck::NoRoot,
        Some(root) => if root.complete && root.current { ParkCheck::Stands } else { ParkCheck::Moved },
    }
}

/// Whether a pending cut is completed now. `boundary` says that it ends a sealed segment, and `froze` that it holds rows to
/// upload, which only an `uploading` caller does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (boundary && (froze ==> uploading))))]
pub fn completes_now(boundary: bool, froze: bool, uploading: bool) -> bool { boundary && (uploading || !froze) }

/// Whether a rolled segment still waits for its drop. A park seals no head before: a cold head names no segment, so nobody would
/// come back for one that stayed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left.tail || left.undated || left.tiled == Some(false))))]
pub fn keeps_rolled(left: RolledLeft) -> bool {
    left.tail || left.undated || match left.tiled {
        Some(tiled) => !tiled,
        None => false,
    }
}

/// Whether a prepared floor and trim may go on the head: nothing that they were judged under changed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (policy.same_holds && policy.same_floor && policy.same_slots && policy.same_pin),
))]
pub fn stays_in_force(policy: Policy) -> bool { policy.same_holds && policy.same_floor && policy.same_slots && policy.same_pin }

/// Whether a checkpoint certifies the cut. A cut of the writer's own segment names a seal, `own`, and the checkpoint is of that
/// position and that chain. Any other cut names none, and its checkpoint is compared with the fold alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (own matches Some(tip) ==> tip.same_position && tip.same_chain),
))]
pub fn certifies_cut(own: Option<SealedTip>) -> bool {
    match own {
        Some(tip) => tip.same_position && tip.same_chain,
        None => true,
    }
}

/// Where the frame chain of the next root begins.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ChainStart {
    /// At the chain that the newest root names.
    Published,
    /// At the seed of the log, whose first position follows this one.
    Seeded(u64),
    /// The newest root covers more than the next one would.
    Behind,
    /// The log lost its first records, and no root names the chain over them.
    Trimmed,
    /// The log has no first position.
    NoFirst,
}

/// `newest` is the frontier of the newest root, `through` that of the next one, and `first` the first position that the log
/// still holds. The log of a `forked` database starts after the root of its parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Published == (newest matches Some(frontier) && frontier <= through),
    out is Behind == (newest matches Some(frontier) && through < frontier),
    out matches ChainStart::Seeded(base) ==> newest is None && (first == 1 || forked) && base + 1 == first,
    out is Trimmed == (newest is None && first != 1 && !forked),
    out is NoFirst == (newest is None && forked && first == 0),
))]
pub fn chain_start(newest: Option<u64>, through: u64, first: u64, forked: bool) -> ChainStart {
    match newest {
        Some(frontier) => if frontier <= through { ChainStart::Published } else { ChainStart::Behind },
        None => {
            if first != 1 && !forked {
                ChainStart::Trimmed
            } else if first == 0 {
                ChainStart::NoFirst
            } else {
                ChainStart::Seeded(first - 1)
            }
        }
    }
}

/// The version that an upload claims its content is taken from: the pending `cut`'s, whose files and root hold the state
/// there, or the `head`'s. It names no version past the head, which an erase or a declared loss would take for content.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= head,
    cut matches Some(at) ==> out <= at,
    out == head || cut == Some(out),
))]
pub fn projected(head: u64, cut: Option<u64>) -> u64 {
    match cut {
        Some(at) => if at < head { at } else { head },
        None => head,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_park_needs_a_flushed_head_and_its_newest_root() {
        let root = Some(NewestImage { complete: true, current: true });
        let head = ParkedHead { rows_wait: false, times_wait: false, cutting: false, root };
        assert_eq!(park_check(head), ParkCheck::Stands);
        for waits in [ParkedHead { rows_wait: true, ..head }, ParkedHead { times_wait: true, ..head }, ParkedHead { cutting: true, ..head }] {
            assert_eq!(park_check(waits), ParkCheck::Unflushed);
        }
        assert_eq!(park_check(ParkedHead { root: None, ..head }), ParkCheck::NoRoot);
        for root in [NewestImage { complete: false, current: true }, NewestImage { complete: true, current: false }] {
            assert_eq!(park_check(ParkedHead { root: Some(root), ..head }), ParkCheck::Moved);
        }
    }

    #[test]
    fn a_park_waits_for_every_rolled_segment() {
        let gone = RolledLeft { tail: false, undated: false, tiled: Some(true) };
        assert!(!keeps_rolled(gone) && !keeps_rolled(RolledLeft { tiled: None, ..gone }));
        assert!(keeps_rolled(RolledLeft { tail: true, ..gone }) && keeps_rolled(RolledLeft { undated: true, ..gone }));
        assert!(keeps_rolled(RolledLeft { tiled: Some(false), ..gone }));
    }

    #[test]
    fn a_chain_starts_at_the_newest_root_or_at_the_first_record() {
        assert_eq!(chain_start(Some(7), 7, 5, false), ChainStart::Published);
        assert_eq!(chain_start(Some(8), 7, 1, false), ChainStart::Behind);
        assert_eq!(chain_start(None, 7, 1, false), ChainStart::Seeded(0));
        assert_eq!(chain_start(None, 7, 5, true), ChainStart::Seeded(4));
        assert_eq!(chain_start(None, 7, 5, false), ChainStart::Trimmed);
        assert_eq!(chain_start(None, 7, 0, false), ChainStart::Trimmed);
        assert_eq!(chain_start(None, 7, 0, true), ChainStart::NoFirst);
    }

    #[test]
    fn an_upload_names_the_version_of_its_cut() {
        assert_eq!(projected(9, Some(7)), 7);
        assert_eq!(projected(9, Some(11)), 9);
        assert_eq!(projected(9, None), 9);
    }

    #[test]
    fn only_a_boundary_is_completed_and_its_rows_only_by_an_upload() {
        assert!(completes_now(true, false, false) && completes_now(true, true, true));
        assert!(!completes_now(true, true, false) && !completes_now(false, false, true));
    }
}
