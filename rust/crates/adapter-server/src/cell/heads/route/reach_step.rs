//! Who reaches the directory reads of a node: the feeds of its pool, the journal of its cell, what is told of one database,
//! and the feed of one owner. Verus area `directory_reach`.
//!
//! The driver compares the cell, the pool and the rights of a capability with what the call asks. These functions alone say
//! what follows, so no read is served to a capability of another cell or pool, or without its right.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_value::text_order::{texts_compare_by_their_bytes, two_texts};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a database, a seat or a capability is of the pool that is asked for. A read of a head, of a sealed database or of
/// an owner compares what the directory says with the pool that it serves, before the read and again where its answer leaves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bound@ == asked@)))]
pub(super) fn in_pool(bound: &str, asked: &str) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        texts_compare_by_their_bytes();
        two_texts(bound@, asked@);
    }
    matches!(str::cmp(bound, asked), Ordering::Equal)
}

/// A capability that asks for a read of one pool, compared with this node.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct PoolHeld {
    /// It is of the cell of this node.
    pub(super) cell: bool,
    /// It is of the pool of this node.
    pub(super) pool: bool,
    /// Whether it holds Read on what is asked. Absent when its rights could not be judged.
    pub(super) reads: Option<bool>,
}

/// Whether a read of the feed or of the deadlines of a pool is served.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PoolReach {
    Served,
    /// The request names another pool than the one that this node serves.
    NotThisPool,
    Forbidden,
    /// The caller gets the error that kept its rights from being judged.
    Unjudged,
}

/// `asks_this_pool` says that the request names the pool of this node. `held` is absent for a caller without a capability.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Served <==> asks_this_pool && held is Some && held->0.cell && held->0.pool && held->0.reads == Some(true),
    out is NotThisPool <==> !asks_this_pool,
    out is Unjudged <==> asks_this_pool && held is Some && held->0.cell && held->0.pool && held->0.reads is None,
))]
pub(super) fn pool_reach(asks_this_pool: bool, held: Option<PoolHeld>) -> PoolReach {
    if !asks_this_pool { return PoolReach::NotThisPool; }
    match held {
        Some(PoolHeld { cell: true, pool: true, reads: Some(true) }) => PoolReach::Served,
        Some(PoolHeld { cell: true, pool: true, reads: None }) => PoolReach::Unjudged,
        _ => PoolReach::Forbidden,
    }
}

/// A read that any node of the cell answers.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CellRead {
    /// The sizes that the pool of this node states.
    Envelope,
    /// The route, the end or the birth of one database. Whether the caller reads that database is judged after this.
    Database,
    /// The routes of every database of the cell.
    Journal,
    /// What databases retain. The database is judged after this.
    Footprint,
}

/// A capability that asks for a read of the cell, compared with this node.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct CellHeld {
    pub(super) cell: bool,
    /// Its ceiling is no pool but the whole cell.
    pub(super) cell_wide: bool,
    /// Whether it holds the right of the read: Read on the cell for the journal, ReadFootprint for a footprint. An envelope
    /// and what is told of one database ask for no right here.
    pub(super) right: bool,
    /// It covers every label.
    pub(super) every_label: bool,
}

/// Whether the read goes on. `held` is absent for a caller without a capability, whom the grants on names admit elsewhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (match held {
    None => read is Envelope,
    Some(held) => held.cell
        && (read is Journal ==> held.cell_wide && held.right)
        && (read is Footprint ==> held.every_label && held.right),
})))]
pub(super) fn cell_reach(read: CellRead, held: Option<CellHeld>) -> bool {
    let Some(held) = held else {
        return match read {
            CellRead::Envelope => true,
            CellRead::Database | CellRead::Journal | CellRead::Footprint => false,
        };
    };
    held.cell && match read {
        CellRead::Envelope | CellRead::Database => true,
        CellRead::Journal => held.cell_wide && held.right,
        CellRead::Footprint => held.every_label && held.right,
    }
}

/// Whether a read that no epoch of a writer bounds may answer: a feed, a list of deadlines or a sealed database. A caller
/// that names an epoch would take the answer for one of that epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (writer_epoch is None)))]
pub(super) fn stands_without_epoch(writer_epoch: Option<u64>) -> bool {
    match writer_epoch {
        None => true,
        Some(_) => false,
    }
}

/// Where the owner of a feed's cells has its seat.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SeatReach {
    Here,
    /// The caller is sent to the pool of the seat.
    Elsewhere,
    /// The seat is in this pool and its owner has no installed head yet.
    NotYet,
}

/// Whether this node serves the feed of the owner that holds the asked cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Here <==> in_this_pool && installed,
    out is Elsewhere <==> !in_this_pool,
))]
pub(super) fn seat_reach(in_this_pool: bool, installed: bool) -> SeatReach {
    if !in_this_pool { return SeatReach::Elsewhere; }
    if installed { SeatReach::Here } else { SeatReach::NotYet }
}

/// Whether the owner that holds the cells now is the one that the feed is of. An open feed holds the ordinal and the database
/// of its owner, and an opening may name the ordinal that it expects.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ((expected is None || expected->0 == ordinal) && same_database)))]
pub(super) fn same_owner(expected: Option<u32>, ordinal: u32, same_database: bool) -> bool {
    same_database && match expected {
        None => true,
        Some(expected) => expected == ordinal,
    }
}

/// A feed can advertise wakes only where the node can also recover a missed page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> watches_pool && reads_seals))]
pub(super) fn counter_installed(watches_pool: bool, reads_seals: bool) -> bool {
    reads_seals && watches_pool
}

/// Both a feed and a recovery page disclose owners across all labels.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unrestricted && capability))]
pub(super) fn counter_reader(capability: bool, unrestricted: bool) -> bool {
    capability && unrestricted
}

/// The counter view discloses every label in the named pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> capability && unrestricted && same_pool,
))]
pub(super) fn counter_reach(capability: bool, unrestricted: bool, same_pool: bool) -> bool {
    same_pool && counter_reader(capability, unrestricted)
}

/// An absent writer (moved or gone) never stands for epoch zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> current == Some(named)))]
pub(super) fn counter_writer(current: Option<u64>, named: u64) -> bool {
    match current {
        Some(epoch) => epoch == named,
        None => false,
    }
}

/// A partial projection keeps its wakes, but leaves the database on the recovery queue.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    read matches Ok((wakes, next)) ==> out.0 == wakes && out.1 == (next is Some),
    read is Err ==> out.0@.len() == 0 && out.1,
))]
pub(super) fn counter_projection<W, E>(read: Result<(Vec<W>, Option<u32>), E>) -> (Vec<W>, bool) {
    match read {
        Ok((wakes, next)) => (wakes, next.is_some()),
        Err(_) => (Vec::new(), true),
    }
}

/// A resume is scoped by both the database incarnation and the serving writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> encoded == Some(incarnation) && writer == serving,
    out matches Some(owner) ==> owner == after,
))]
pub(super) fn counter_resume(
    encoded: Option<[u8; 24]>, incarnation: [u8; 24], writer: u64, serving: u64, after: u32,
) -> Option<u32> {
    let Some(stated) = encoded else { return None };
    let same = stated == incarnation;
    #[cfg(verus_keep_ghost)]
    proof! {
        if same { assert(stated =~= incarnation); }
    }
    if same && writer == serving { Some(after) } else { None }
}

/// The feed clips the database when either budget runs out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> index < 8 && wakes < 128 && visits > 0,
    out matches Some(limit) ==> 0 < limit <= visits && wakes + limit <= 128
        && (limit == visits || wakes + limit == 128),
))]
pub(super) fn wake_budget(index: usize, wakes: usize, visits: usize) -> Option<usize> {
    if index >= 8 || wakes >= 128 || visits == 0 { return None; }
    let remaining = 128 - wakes;
    Some(if visits < remaining { visits } else { remaining })
}

/// The home owner occurs once, at the beginning of a projection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> after is None && limit > 0))]
pub(super) fn visits_home(after: Option<u32>, limit: usize) -> bool {
    after.is_none() && limit != 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn counter_recovery_and_the_feed_require_the_same_reader_and_writer() {
        assert!(counter_installed(true, true));
        for (watch, reader) in [(false, true), (true, false), (false, false)] {
            assert!(!counter_installed(watch, reader));
        }
        for capability in [false, true] {
            for unrestricted in [false, true] {
                assert_eq!(counter_reader(capability, unrestricted), capability && unrestricted);
                assert_eq!(counter_reach(capability, unrestricted, true), counter_reader(capability, unrestricted));
                assert!(!counter_reach(capability, unrestricted, false));
            }
        }
        assert!(!counter_writer(None, 0));
        assert!(counter_writer(Some(0), 0));
        assert!(!counter_writer(Some(1), 0));
    }

    #[test]
    fn a_partial_or_failed_projection_requires_recovery() {
        assert_eq!(counter_projection::<_, ()>(Ok((vec![7], Some(0)))), (vec![7], true));
        assert_eq!(counter_projection::<_, ()>(Ok((vec![7], None))), (vec![7], false));
        assert_eq!(counter_projection::<u8, _>(Err(())), (vec![], true));
    }

    #[test]
    fn a_counter_resume_keeps_zero_and_refuses_a_moved_writer_or_database() {
        let incarnation = [3; 24];
        assert_eq!(counter_resume(Some(incarnation), incarnation, 1, 1, 0), Some(0));
        assert_eq!(counter_resume(Some(incarnation), incarnation, 1, 2, 0), None);
        assert_eq!(counter_resume(Some([4; 24]), incarnation, 1, 1, 0), None);
        assert_eq!(counter_resume(None, incarnation, 1, 1, 0), None);
        assert!(!visits_home(Some(0), 32));
    }

    #[test]
    fn wake_visits_stop_at_both_feed_limits() {
        assert_eq!(wake_budget(7, 0, 32), Some(32));
        assert_eq!(wake_budget(7, 127, 32), Some(1));
        assert_eq!(wake_budget(7, 128, 32), None);
        assert_eq!(wake_budget(8, 0, 32), None);
        assert_eq!(wake_budget(0, usize::MAX, 32), None);
    }

    #[test]
    fn only_the_same_name_is_the_same_pool() {
        assert!(in_pool("home", "home"));
        for other in ["", "hom", "home2", "Home", "iome"] {
            assert!(!in_pool(other, "home") && !in_pool("home", other), "{other}");
        }
    }

    #[test]
    fn a_capability_of_another_cell_or_pool_reads_no_feed() {
        for (cell, pool) in [(false, true), (true, false), (false, false)] {
            assert_eq!(pool_reach(true, Some(PoolHeld { cell, pool, reads: Some(true) })), PoolReach::Forbidden);
        }
        assert_eq!(pool_reach(true, None), PoolReach::Forbidden);
    }

    #[test]
    fn the_journal_needs_a_ceiling_over_the_whole_cell() {
        let held = CellHeld { cell: true, cell_wide: false, right: true, every_label: true };
        assert!(!cell_reach(CellRead::Journal, Some(held)));
        assert!(cell_reach(CellRead::Footprint, Some(held)));
    }
}
