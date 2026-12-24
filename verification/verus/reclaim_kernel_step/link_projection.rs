// Projections of `removal_step`, `skips_coverage_step`, `lost_step`, `unread_step`, `owed_step`, `later_holds_step`,
// `original_dropped_first`, `drop_writer_step`, `drop_fence_step` and `suspend_writer_step` onto
// `RTDB.Reclaim.Kernel.{decideRemoval, endingSkipsCoverage, Ending.lost, unreadStep, owedStep, laterHolds, originalDroppedFirst, dropWriter, dropFence, suspendWriter}` for
// `verification/rtdb/link`
// (`areas/reclaim_kernel_step`). `hold_until` links directly from the
// production contract. A reader and a successor are projected to naturals, an ending to its kind code (0 dropped,
// 1 lost, 2 unborn, 3 unsealed fork), its end position and its inherited cut.
use crate::production::{
    DisposalFacts, DroppedOriginal, EndedBranch, EndingStep, FamilyReaders, HoldOrigin, HoldRuling, LaterHolds, OwedFacts, OwedStep, Removal, UnreadFacts,
    SuspendWriter, UnreadStep, drop_fence_step, drop_writer_step, later_holds_step, lost_step, original_dropped_first, original_dropped_first_of, owed_step, removal_step,
    skips_coverage_step, suspend_writer_step,
    unread_step,
};
use vstd::prelude::*;

verus! {

/// `decideRemoval` on complete reachability evidence, coded: 0 unknown coverage, 1 unsettled retirement, 2 reached
/// by the reader, 3 live claim, 4 delete.
// lean-link: reclaim_kernel_step = RTDB.Reclaim.Kernel.decideRemoval
pub open spec fn removal_code(
    coverage_known: bool, unsettled: bool, reached: Option<nat>, unrooted_tail: bool, live_claim: bool,
) -> (int, int) {
    if !coverage_known { (0, 0) }
    else if unsettled { (1, 0) }
    else {
        match reached {
            Some(reader) => (2, reader as int),
            None => if unrooted_tail || live_claim { (3, 0) } else { (4, 0) },
        }
    }
}

/// `endingSkipsCoverage` over the ending's kind code, end position and inherited cut.
// lean-link: reclaim_kernel_step = RTDB.Reclaim.Kernel.endingSkipsCoverage
pub open spec fn skips_code(kind: int, end_position: nat, inherited_cut: nat) -> bool {
    if kind == 2 { true }
    else if kind == 3 { end_position == inherited_cut }
    else { false }
}

/// `Ending.lost`'s successor: a declared loss names the successor it was given, and none without one.
// lean-link: reclaim_kernel_step = RTDB.Reclaim.Kernel.Ending.lost
pub open spec fn lost_code(successor: Option<nat>) -> Option<nat> {
    successor
}

/// `unreadStep` coded: 0 keep, 1 record, 2 excused. The readers are 0 unknown, 1 nobody, 2 living.
// lean-link: reclaim_kernel_step = RTDB.Reclaim.Kernel.unreadStep
pub open spec fn unread_code(
    dropped: bool, staging: bool, no_hold: bool, hold_current: bool, recorded: bool, readers: int, accounted: bool,
) -> int {
    if !dropped || !no_hold || !hold_current || staging { 0 }
    else if readers == 1 || readers == 2 { if !accounted { 0 } else if recorded { 2 } else { 1 } }
    else { 0 }
}

/// `owedStep` coded: 0 close, 1 record, 2 wait. The readers are coded as for `unread_code`.
// lean-link: reclaim_kernel_step = RTDB.Reclaim.Kernel.owedStep
pub open spec fn owed_code(
    readers: int, masked: bool, published: bool, opened_clear: bool, impossible: bool, recorded: bool,
) -> int {
    if readers == 1 || !masked || published || opened_clear { 0 }
    else if !impossible || readers != 2 { 2 }
    else if recorded { 0 }
    else { 1 }
}

pub fn owed_projects_to_the_link(
    readers: u8, masked: bool, published: bool, opened_clear: bool, impossible: bool, recorded: bool,
) {
    let family = if readers == 1 {
        FamilyReaders::Nobody
    } else if readers == 2 {
        FamilyReaders::Living
    } else {
        FamilyReaders::Unknown
    };
    let step = owed_step(&OwedFacts { readers: family, masked, published, opened_clear, impossible, recorded });
    let ghost observed = match step {
        OwedStep::Close => 0int,
        OwedStep::Record => 1int,
        OwedStep::Wait => 2int,
    };
    assert(observed == owed_code(readers as int, masked, published, opened_clear, impossible, recorded));
}

/// `dropWriter` coded: 1 if the order's writer epoch still stands.
// lean-link: reclaim_kernel_step = RTDB.Reclaim.Kernel.dropWriter
pub open spec fn writer_code(named: nat, current: nat, suspended: Option<nat>, barred: bool) -> int {
    match suspended {
        Some(epoch) => if named == epoch || (barred && named == current) { 1 } else { 0 },
        None => if barred && named == current { 1 } else { 0 },
    }
}

pub fn drop_writer_projects_to_the_link(named: u64, current: u64, suspended: Option<u64>, barred: bool) {
    let accepted = drop_writer_step(named, current, suspended, barred);
    let ghost observed = if accepted { 1int } else { 0int };
    let ghost frozen: Option<nat> = match suspended { Some(epoch) => Some(epoch as nat), None => None };
    assert(observed == writer_code(named as nat, current as nat, frozen, barred));
}

/// `dropFence` coded: 1 if the decision was taken over the suspension that stands.
// lean-link: reclaim_kernel_step = RTDB.Reclaim.Kernel.dropFence
pub open spec fn fence_code(told: Option<nat>, read: Option<nat>, fence: Option<nat>, barred: bool) -> int {
    match told {
        None => if barred { 1 } else { 0 },
        Some(told) => match fence {
            None => 0,
            Some(fence) => match read {
                None => if told == fence { 1 } else { 0 },
                Some(read) => if told == fence && told <= read { 1 } else { 0 },
            },
        },
    }
}

// lean-link: reclaim_kernel_step
pub open spec fn as_nat(place: Option<u64>) -> Option<nat> {
    match place { Some(place) => Some(place as nat), None => None }
}

pub fn drop_fence_projects_to_the_link(told: Option<u64>, read: Option<u64>, fence: Option<u64>, barred: bool) {
    let accepted = drop_fence_step(told, read, fence, barred);
    let ghost observed = if accepted { 1int } else { 0int };
    assert(observed == fence_code(as_nat(told), as_nat(read), as_nat(fence), barred));
}

/// `suspendWriter` coded: 0 frozen, 1 newer, 2 retired.
// lean-link: reclaim_kernel_step = RTDB.Reclaim.Kernel.suspendWriter
pub open spec fn suspend_code(named: nat, current: nat, retired: nat) -> int {
    if named <= retired { 2 } else if current < named { 1 } else { 0 }
}

pub fn suspend_writer_projects_to_the_link(named: u64, current: u64, retired: u64) {
    let step = suspend_writer_step(named, current, retired);
    let ghost observed = match step {
        SuspendWriter::Frozen => 0int,
        SuspendWriter::Newer => 1int,
        SuspendWriter::Retired => 2int,
    };
    assert(observed == suspend_code(named as nat, current as nat, retired as nat));
}

/// `originalDroppedFirst` coded: 1 if the drop of the original settles its branch. `own` and `above` are the founder and the
/// parent of the original, `writer` and `fence` say that its order names both, and `same` that both orders have one ruling.
// lean-link: reclaim_kernel_step = RTDB.Reclaim.Kernel.originalDroppedFirst
pub open spec fn dropped_code(
    source: nat, founder: nat, name: nat, own: Option<nat>, above: Option<nat>, writer: bool, fence: bool, same: bool,
) -> int {
    match own {
        None => 0,
        Some(own) => match above {
            None => if name == source && founder == source && own == source && writer && fence && same { 1 } else { 0 },
            Some(above) => 0,
        },
    }
}

pub fn original_dropped_projects_to_the_link(parent: u128, founder: u128, ruling: HoldRuling, original: DroppedOriginal) {
    let settled = original_dropped_first(parent, founder, ruling, &original);
    let ghost observed = if settled { 1int } else { 0int };
    let ghost own: Option<nat> = match original.founder { Some(id) => Some(id as nat), None => None };
    let ghost above: Option<nat> = match original.parent { Some(id) => Some(id as nat), None => None };
    assert(observed == dropped_code(
        parent as nat, founder as nat, original.database as nat, own, above, original.writer_epoch is Some, original.fence is Some,
        ruling == original.ruling,
    ));
}

/// `laterHolds` coded: 0 possible, 1 closed before the order, 2 the branch ended first, 3 its original was dropped first.
/// `branch` and `original` count only if the order names an end. `writer` says that it names a writer epoch, whose value does
/// not count. `dropped` is the answer of `original_dropped_first`. `listed` says that the decision was taken for this database.
// lean-link: reclaim_kernel_step = RTDB.Reclaim.Kernel.laterHolds
pub open spec fn later_code(
    listed: bool, database: nat, founder: Option<nat>, parent: Option<nat>, ended: bool, writer: bool, branch: nat, original: nat, dropped: bool,
) -> int {
    if !listed { 0 } else { match parent {
        Some(source) => if ended && branch == database && original == source { 2 } else {
            match founder {
                Some(first) => if !ended && writer && dropped { 3 } else { 0 },
                None => 0,
            }
        },
        None => match founder {
            Some(first) => if !ended && writer && first == database { 1 } else { 0 },
            None => 0,
        },
    } }
}

pub fn later_holds_projects_to_the_link(
    database: u128, founder: Option<u128>, parent: Option<u128>, ended: bool, writer: bool, epoch: u64, branch: u128, original: u128,
    ruling: Option<HoldRuling>, drop: Option<DroppedOriginal>, listed: bool,
) {
    let origin = HoldOrigin {
        database, founder, parent, ended: if ended { Some(EndedBranch { branch, original }) } else { None },
        writer_epoch: if writer { Some(epoch) } else { None }, ruling, original: drop, listed,
    };
    let later = later_holds_step(&origin);
    let ghost observed = match later {
        LaterHolds::Possible => 0int,
        LaterHolds::ClosedBeforeOrder => 1int,
        LaterHolds::BranchEndedFirst => 2int,
        LaterHolds::OriginalDroppedFirst => 3int,
        LaterHolds::SettledAtAdmission => 4int,
    };
    let ghost first: Option<nat> = match founder { Some(id) => Some(id as nat), None => None };
    let ghost source: Option<nat> = match parent { Some(id) => Some(id as nat), None => None };
    let ghost dropped = match (parent, founder, ruling, drop) {
        (Some(parent), Some(founder), Some(ruling), Some(drop)) => original_dropped_first_of(parent, founder, ruling, drop),
        _ => false,
    };
    assert(observed == later_code(listed, database as nat, first, source, ended, writer, branch as nat, original as nat, dropped));
}

pub fn unread_projects_to_the_link(
    dropped: bool, staging: bool, no_hold: bool, hold_current: bool, recorded: bool, readers: u8, accounted: bool, successor: u64,
) {
    let ending = if dropped { EndingStep::Dropped } else { EndingStep::Lost(successor) };
    let family = if readers == 1 {
        FamilyReaders::Nobody
    } else if readers == 2 {
        FamilyReaders::Living
    } else {
        FamilyReaders::Unknown
    };
    let facts = DisposalFacts::<i64, u64> {
        ending,
        held: None,
        successor_rooted_or_ended: false,
        coverage_known: false,
        has_root_objects: true,
        has_root_register: true,
        has_final_retirement: false,
        tombstone_present: false,
        has_fork_staging_writers: staging,
        lineage_holds: true,
        inventory_empty: false,
        issued_instance: false,
        unread: UnreadFacts { recorded, no_hold, hold_current, readers: family, accounted },
    };
    let step = unread_step(&facts);
    let ghost observed = match step {
        UnreadStep::Keep => 0int,
        UnreadStep::Record => 1int,
        UnreadStep::Excused => 2int,
    };
    assert(observed == unread_code(dropped, staging, no_hold, hold_current, recorded, readers as int, accounted));
}

pub fn removal_projects_to_the_link(
    coverage_known: bool, unsettled: bool, present: bool, reader: u64, unrooted_tail: bool, live_claim: bool,
) {
    let reached = if present { Some(reader) } else { None };
    let step = removal_step(coverage_known, unsettled, reached, unrooted_tail, live_claim);
    let ghost observed = match step {
        Removal::KeepUnknownCoverage => (0int, 0int),
        Removal::KeepUnsettledRetirement => (1int, 0int),
        Removal::KeepReached(found) => (2int, found as int),
        Removal::KeepLiveClaim => (3int, 0int),
        Removal::Delete => (4int, 0int),
    };
    assert(observed == removal_code(coverage_known, unsettled, if present { Some(reader as nat) } else { None },
        unrooted_tail, live_claim));
}

pub fn skips_coverage_projects_to_the_link(kind: u8, end_position: u64, inherited_cut: u64, successor: u64) {
    let ending = if kind == 0 {
        EndingStep::Dropped
    } else if kind == 1 {
        EndingStep::Lost(successor)
    } else if kind == 2 {
        EndingStep::Unborn
    } else {
        EndingStep::UnsealedFork { end_position, inherited_cut }
    };
    let skips = skips_coverage_step(&ending);
    let ghost code: int = if kind == 0 { 0 } else if kind == 1 { 1 } else if kind == 2 { 2 } else { 3 };
    assert(skips == skips_code(code, end_position as nat, inherited_cut as nat));
}

pub fn lost_projects_to_the_link(present: bool, successor: u64) {
    let named = if present { Some(successor) } else { None };
    let ending = lost_step(named);
    let ghost observed: Option<nat> = match ending {
        Some(named_successor) => Some(named_successor as nat),
        None => None,
    };
    assert(observed == lost_code(if present { Some(successor as nat) } else { None }));
}

}
