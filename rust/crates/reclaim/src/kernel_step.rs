//! The pass D kernel's decisions over plain integers and booleans (Pass D §2, laws 1 to 8).
//!
//! Self-contained so that a proof area can mount it: it imports nothing, names no object key, time or budget type, and
//! walks no ordered-collection range. [`later_holds_step`] alone compares databases, by the number of their ids. Opaque readers, successors and hold deadlines
//! are type parameters. Callers project evidence and translate verdicts:
//! [`crate::removal::decide_object_removal`],
//! [`crate::removal::claim_collectable`], [`crate::removal::rank_root_objects`]'s checkpoint selection and root verdict,
//! [`crate::disposal::retention_hold_active`],
//! [`crate::disposal::disposal_verdict`] and [`crate::evidence::CheckedEnding::lost`].
//!
//! `verification/verus/reclaim_kernel_step` mounts this file. Its contracts state the decisions of
//! `RTDB.Reclaim.Kernel` (`retentionHoldActive`, `decideRemoval`, `endingSkipsCoverage`,
//! `verdictWith`, `Ending.lost`); the spec functions below are ghost-only.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `logkeeper_law::witness_passed`'s contract, verbatim (Lean `Logkeeper.WitnessedTime` `Witness.passed`): a
/// deadline is passed only at a keeper-witnessed floor at or past it, and silence never passes. This kernel imports
/// nothing, so it states the law's contract instead of calling it: the foreign contract `logkeeper-witness-passed`
/// (`verification/verus/foreign_contracts/leaves.json`), proved over the shipped rule by Logkeeper's `witnessed_time`
/// area.
// lean-link: reclaim_kernel_step
pub open spec fn witness_passed(floor: Option<i64>, deadline: i64) -> bool {
    match floor { Some(lo) => deadline <= lo, None => false }
}

/// `retentionHoldActive` on a drop's deadline: a tombstone or a destroyed lineage releases it, and otherwise it lapses
/// exactly when the keeper witness has passed the deadline ([`witness_passed`]).
// lean-link: reclaim_kernel_step = RTDB.Reclaim.Kernel.retentionHoldActive
pub open spec fn hold_until(
    drop_deadline: Option<i64>, tombstone_present: bool, lineage_destroyed: bool, witness_lower: Option<i64>,
) -> Option<i64> {
    match drop_deadline {
        None => None,
        Some(deadline) => if tombstone_present || lineage_destroyed || witness_passed(witness_lower, deadline) {
            None
        } else {
            Some(deadline)
        },
    }
}

/// Each supplied ordinal lookup observes the same immutable listing.
pub(crate) open spec fn index_map<T, P: Fn(usize) -> T>(read: P, entries: Seq<T>) -> bool {
    &&& forall|i: usize| i < entries.len() ==> #[trigger] call_requires(read, (i,))
    &&& forall|i: usize, answer: T| i < entries.len() && #[trigger] call_ensures(read, (i,), answer)
        ==> answer == entries[i as int]
}

/// A maximum over a strict prefix, including the no-publication case.
pub(crate) open spec fn last_in(entries: Seq<bool>, end: usize, answer: Option<usize>) -> bool {
    match answer {
        None => forall|i: int| 0 <= i < end ==> !#[trigger] entries[i],
        Some(at) => at < end && entries[at as int] && forall|i: int| at < i < end ==> !#[trigger] entries[i],
    }
}

/// If only one publication survives, its immediate predecessor is the
/// conservative restart basis. There is no predecessor at index zero.
pub(crate) open spec fn predecessor(entries: Seq<bool>, newest: usize, previous: Option<usize>) -> bool {
    match previous {
        None => newest == 0,
        Some(at) => at < newest
            && (forall|i: int| at < i < newest ==> !#[trigger] entries[i])
            && (entries[at as int] || (at + 1 == newest && last_in(entries, newest, None))),
    }
}

pub(crate) open spec fn publication_bounds(entries: Seq<bool>, window: Option<PublishedRoots>) -> bool {
    match window {
        None => forall|i: int| 0 <= i < entries.len() ==> !#[trigger] entries[i],
        Some(w) => {
            &&& w.oldest <= w.newest < entries.len()
            &&& entries[w.oldest as int]
            &&& entries[w.newest as int]
            &&& forall|i: int| 0 <= i < entries.len() && #[trigger] entries[i] ==> w.oldest <= i <= w.newest
            &&& predecessor(entries, w.newest, w.previous)
        },
    }
}

/// A timestamp is admissible under the committed annex and the reader
/// lease when the folded floor or the unpinned window also covers it.
/// Use unbounded arithmetic for the window comparison.
pub open spec fn root_time_permitted(
    annex: Option<i64>, folded: i64, published: i64, window: Option<u128>, lease: i64, at: int,
) -> bool {
    &&& at <= match annex { Some(t) => t, None => i64::MIN }
    &&& at <= lease
    &&& at <= folded || (window matches Some(width)
        && at + (if width > i64::MAX { i64::MAX as int } else { width as int }) <= published)
}

pub(crate) open spec fn time_covered(time: Option<i64>, bound: Option<i64>) -> bool {
    match bound {
        None => true,
        Some(limit) => time matches Some(t) && t <= limit,
    }
}

/// Logical frontier and time must both fit. An inherited or empty
/// root has no history coordinates of its own.
pub(crate) open spec fn covered_by(point: RootPoint, floor: RestoreFloor) -> bool {
    point.birth_or_empty || (
        (point.version matches Some(v) && v <= floor.version)
        && time_covered(point.time, floor.time)
        && time_covered(point.time, floor.pin)
        && time_covered(point.time, floor.hold)
    )
}

pub(crate) open spec fn candidate(
    points: Seq<RootPoint>, publications: Seq<bool>, holds: Seq<RootHolds>, roots: PublishedRoots,
    floor: RestoreFloor, i: int,
) -> bool {
    &&& 0 <= i <= roots.newest
    &&& covered_by(points[i], floor)
    &&& points[i].birth_or_empty || publications[i] || (i < roots.oldest && !holds[i].claimed)
}

pub(crate) open spec fn latest_anchor(
    points: Seq<RootPoint>, publications: Seq<bool>, holds: Seq<RootHolds>, roots: PublishedRoots,
    floor: RestoreFloor, anchor: Option<usize>,
) -> bool {
    &&& match anchor {
        None => true,
        Some(i) => candidate(points, publications, holds, roots, floor, i as int),
    }
    &&& forall|i: int| #[trigger] candidate(points, publications, holds, roots, floor, i)
        ==> (anchor matches Some(at) && i <= at)
}

/// The checked replacement supersedes only when its basis is the newest
/// publication this scan selected. The superseding position is that
/// root's own physical position, never one the caller supplies.
pub(crate) open spec fn superseding_at<K>(
    objects: Seq<(K, u64, Replacement)>, published: Option<PublishedRoots>,
) -> Option<u64> {
    match published {
        Some(w) => if objects[w.newest as int].2.basis { Some(objects[w.newest as int].1) } else { None },
        None => None,
    }
}

pub(crate) open spec fn replaced(point: RootPoint, through: u64, mark: Replacement, superseding: Option<u64>) -> bool {
    superseding matches Some(position) && (if point.birth_or_empty { mark.materialized_birth } else { through < position })
}

pub(crate) open spec fn independent_hold(holds: RootHolds) -> bool {
    holds.registered || holds.fork || holds.birth || holds.claimed
}

/// A deletion requires discharge of both independent and local obligations.
/// Supersession releases only the predecessor and restore obligations.
pub(crate) open spec fn root_may_retire(
    policy: RootRetention, index: usize, point: RootPoint, through: u64, mark: Replacement,
    holds: RootHolds,
) -> bool {
    &&& !independent_hold(holds)
    &&& policy.published matches Some(w)
        && index < w.newest
        && (replaced(point, through, mark, policy.superseding)
            || (!(w.previous matches Some(p) && p <= index)
                && policy.anchor != Some(index)
                && covered_by(point, policy.floor)))
}

/// Reason precedence is observable separately from the permission bit.
/// Start with restore coverage, then layer independent custody and the
/// failover window. The checked replacement affects only local coverage.
pub(crate) open spec fn root_reason(
    policy: RootRetention, index: usize, point: RootPoint, through: u64,
    mark: Replacement, holds: RootHolds,
) -> RootDecision {
    let own = !replaced(point, through, mark, policy.superseding);
    let restore = if !own {
        RootDecision::Delete
    } else if policy.anchor == Some(index) {
        RootDecision::RestorableFloor
    } else if covered_by(point, policy.floor) {
        RootDecision::Delete
    } else if point.time matches Some(t) && (policy.floor.hold matches Some(h) && t > h) {
        RootDecision::ScopedHold
    } else if point.time matches Some(t) && (policy.floor.pin matches Some(p) && t > p) {
        RootDecision::Pinned
    } else {
        RootDecision::RestorableFloor
    };
    let protected = if holds.registered { RootDecision::RegisteredRoot }
        else if holds.fork { RootDecision::ForkEdge }
        else if holds.birth { RootDecision::BirthReference }
        else if holds.claimed { RootDecision::LiveClaim }
        else { restore };
    match policy.published {
        None => RootDecision::AboveNewestRoot,
        Some(w) => if index == w.newest { RootDecision::NewestRoot }
            else if w.newest < index { RootDecision::AboveNewestRoot }
            else if own && (w.previous matches Some(p) && p <= index) { RootDecision::PreviousRoot }
            else { protected },
    }
}

/// The four immutable projections supplied by the caller over one ordered listing.
/// The key is opaque. It can be moved into the result without a comparison or copy.
pub(crate) struct RootListing<K> {
    pub publications: Seq<bool>,
    pub points: Seq<RootPoint>,
    pub holds: Seq<RootHolds>,
    pub objects: Seq<(K, u64, Replacement)>,
}

pub(crate) open spec fn lists<K, P: Fn(usize) -> bool, H: Fn(usize) -> RootPoint, C: Fn(usize) -> RootHolds, O: Fn(usize) -> (K, u64, Replacement)>(
    count: nat, is_published: P, point_at: H, inspect: C, object_at: O, listing: RootListing<K>,
) -> bool {
    &&& count == listing.points.len() == listing.publications.len() == listing.holds.len() == listing.objects.len()
    &&& index_map(is_published, listing.publications)
    &&& index_map(point_at, listing.points)
    &&& index_map(inspect, listing.holds)
    &&& index_map(object_at, listing.objects)
}

pub(crate) open spec fn selected_policy<K>(
    listing: RootListing<K>, floor: RestoreFloor, policy: RootRetention,
) -> bool {
    &&& policy.floor == floor
    &&& publication_bounds(listing.publications, policy.published)
    &&& policy.superseding == superseding_at(listing.objects, policy.published)
    &&& match policy.published {
        None => policy.anchor is None,
        Some(roots) => latest_anchor(listing.points, listing.publications, listing.holds, roots, floor, policy.anchor),
    }
}

pub(crate) open spec fn ranked_entry<K>(
    listing: RootListing<K>, policy: RootRetention, index: int, entry: (K, RootDecision),
) -> bool {
    let (key, through, mark) = listing.objects[index];
    let point = listing.points[index];
    let holds = listing.holds[index];
    &&& entry.0 == key
    &&& entry.1 == root_reason(policy, index as usize, point, through, mark, holds)
    &&& (entry.1 is Delete) == root_may_retire(policy, index as usize, point, through, mark, holds)
}

pub(crate) open spec fn ranked_prefix<K>(
    listing: RootListing<K>, policy: RootRetention, entries: Seq<(K, RootDecision)>,
) -> bool {
    forall|i: int| 0 <= i < entries.len() ==> ranked_entry(listing, policy, i, #[trigger] entries[i])
}

/// `claim_collectable`: the end releases every claim; otherwise an older writer epoch (a fork child's birth epoch
/// only once the child has a live root of its own) or a finished erase.
pub open spec fn claim_released(ended: bool, claimant: ClaimStep, registered_epoch: u64, has_live_roots: bool) -> bool {
    ended || match claimant {
        ClaimStep::WriterEpoch(epoch) => epoch < registered_epoch && (epoch != 0 || has_live_roots),
        ClaimStep::EraseJob { active } => !active,
        ClaimStep::Held => false,
    }
}

/// `upload_covered_step`: a published root holds everything that the upload can hold.
pub open spec fn upload_covered(upload: UploadStep, root: Option<RootReach>, ended: Option<TenuresEnded>) -> bool {
    upload.expires == 0 || (root matches Some(root) && {
        ||| match upload.content {
            UploadContent::Root(at) => at <= root.at,
            UploadContent::Version(0) => root.witnessed matches Some(lower) && upload.expires <= lower,
            UploadContent::Version(version) => root.version matches Some(covered) && version <= covered,
        }
        ||| ended matches Some(tenures) && upload.epoch < tenures.below && tenures.through <= root.at
    })
}

/// `decideRemoval` once reachability answered: Unknown is Keep, before anything else.
pub open spec fn removal_of<R>(
    coverage_known: bool, unsettled: bool, reached: Option<R>, unrooted_tail: bool, live_claim: bool,
) -> Removal<R> {
    if !coverage_known {
        Removal::KeepUnknownCoverage
    } else if unsettled {
        Removal::KeepUnsettledRetirement
    } else {
        match reached {
            Some(found) => Removal::KeepReached(found),
            None => if live_claim || unrooted_tail { Removal::KeepLiveClaim } else { Removal::Delete },
        }
    }
}

/// `endingSkipsCoverage`: only Unborn and an UnsealedFork ended at its inherited cut.
pub open spec fn skips_coverage<S>(ending: EndingStep<S>) -> bool {
    match ending {
        EndingStep::Unborn => true,
        EndingStep::UnsealedFork { end_position: ended_at, inherited_cut: cut } => ended_at == cut,
        EndingStep::Dropped => false,
        EndingStep::Lost(_) => false,
    }
}

/// `dropWriter`: the order names the writer epoch that the suspension froze. Only over a head that nothing can suspend may it
/// name the head's own.
pub open spec fn drop_writer_of(named: u64, current: u64, suspended: Option<u64>, barred: bool) -> bool {
    suspended == Some(named) || (barred && named == current)
}

/// `dropFence`: a decision that read a list of holds carries the fence of the suspension that stands, and reaches it where the
/// holds were read in the dropped database. Only over a head that nothing can suspend may it carry none.
pub open spec fn drop_fence_of(told: Option<u64>, read: Option<u64>, fence: Option<u64>, barred: bool) -> bool {
    match told {
        Some(told) => fence == Some(told) && match read {
            Some(read) => told <= read,
            None => true,
        },
        None => barred,
    }
}

/// `suspendWriter`: an epoch is frozen unless a resume retired it or no writer has had it yet.
pub open spec fn suspend_writer_of(named: u64, current: u64, retired: u64) -> SuspendWriter {
    if named <= retired {
        SuspendWriter::Retired
    } else if current < named {
        SuspendWriter::Newer
    } else {
        SuspendWriter::Frozen
    }
}

/// `originalDroppedFirst`: the parent founded the family, was itself forked from nothing, and was dropped over a frozen writer
/// under the same ruling as the branch.
pub open spec fn original_dropped_first_of(parent: u128, founder: u128, ruling: HoldRuling, original: DroppedOriginal) -> bool {
    &&& original.database == parent
    &&& founder == parent
    &&& original.founder == Some(parent)
    &&& original.parent is None
    &&& original.writer_epoch is Some
    &&& original.fence is Some
    &&& ruling == original.ruling
}

/// `laterHolds`: an order that ends a branch is judged only as that. It must name this database and the parent it was
/// forked from. Every other order must name a writer epoch, and is final for a founder without a parent, or for a branch
/// whose original was dropped first ([`original_dropped_first_of`]). A decision about another database settles nothing.
pub open spec fn later_holds_of(origin: HoldOrigin) -> LaterHolds {
    if origin.listed { listed_holds_of(origin) } else { LaterHolds::Possible }
}

/// [`later_holds_of`] for a decision that was taken for this database.
pub open spec fn listed_holds_of(origin: HoldOrigin) -> LaterHolds {
    match (origin.ended, origin.parent, origin.founder, origin.writer_epoch) {
        (Some(ended), Some(parent), _, _) => if ended.branch == origin.database && ended.original == parent {
            LaterHolds::BranchEndedFirst
        } else {
            LaterHolds::Possible
        },
        (None, None, Some(founder), Some(_)) => if founder == origin.database {
            LaterHolds::ClosedBeforeOrder
        } else {
            LaterHolds::Possible
        },
        (None, Some(parent), Some(founder), Some(_)) => match (origin.ruling, origin.original) {
            (Some(ruling), Some(original)) => if original_dropped_first_of(parent, founder, ruling, original) {
                LaterHolds::OriginalDroppedFirst
            } else {
                LaterHolds::Possible
            },
            _ => LaterHolds::Possible,
        },
        _ => LaterHolds::Possible,
    }
}

/// `unreadStep`: only a drop is ever excused from coverage, and only while no hold applies, no fork is being staged and
/// the living readers of the family are known. What an outage could hide from them or from the incident must be accounted for.
/// The incident is recorded before anything is excused.
pub open spec fn unread_of<H, S>(facts: DisposalFacts<H, S>) -> UnreadStep {
    if !(facts.ending is Dropped) || !facts.unread.no_hold || facts.has_fork_staging_writers
        || !facts.unread.hold_current || facts.unread.readers is Unknown || !facts.unread.accounted
    {
        UnreadStep::Keep
    } else if facts.unread.recorded {
        UnreadStep::Excused
    } else {
        UnreadStep::Record
    }
}

/// `owedStep`: the masking mark closes over the newest erase only if nobody else reads, no masking record stands above the
/// newest root, the erase is published, or every position above that root opened and owes none. The one exception is an erase
/// that can never be published, and it is on record for every living reader first.
pub open spec fn owed_of(facts: OwedFacts) -> OwedStep {
    if facts.readers is Nobody || !facts.masked || facts.published || facts.opened_clear {
        OwedStep::Close
    } else if !facts.impossible || facts.readers is Unknown {
        OwedStep::Wait
    } else if facts.recorded {
        OwedStep::Close
    } else {
        OwedStep::Record
    }
}

/// Coverage is certified, or the ending has nothing of its own to certify, or the unread range is excused.
pub open spec fn coverage_settled<H, S>(facts: DisposalFacts<H, S>) -> bool {
    facts.coverage_known || skips_coverage(facts.ending) || unread_of(facts) is Excused
}

/// What an ending with unsettled coverage waits for: its incident once everything else is proven, else its coverage.
pub open spec fn uncovered_of<H, S>(facts: DisposalFacts<H, S>) -> Disposal<H, S> {
    if unread_of(facts) is Record { Disposal::RecordUnread } else { Disposal::AwaitCoverage }
}

/// `swept`: tombstoned, coverage settled, and every prefix, register, root object, erase record and
/// lineage hold clear.
pub open spec fn swept_clear<H, S>(facts: DisposalFacts<H, S>) -> bool {
    &&& facts.tombstone_present
    &&& coverage_settled(facts)
    &&& !facts.has_root_objects
    &&& !facts.has_root_register
    &&& !facts.lineage_holds
    &&& facts.inventory_empty
}

/// `retireStep`: a loss awaits its successor, and every ending its settled coverage;
/// then one retire step serves every ending.
pub open spec fn retire_of<H, S>(facts: DisposalFacts<H, S>) -> Disposal<H, S> {
    match facts.ending {
        EndingStep::Lost(successor) if !facts.successor_rooted_or_ended => Disposal::AwaitSuccessor(successor),
        _ => if !coverage_settled(facts) {
            uncovered_of(facts)
        } else {
            Disposal::Retire {
                include_root_objects: facts.ending is Lost,
                tombstone_names_parent: !((facts.ending is Lost) && facts.lineage_holds),
            }
        },
    }
}

/// `verdictWith` over the hold the caller judged (`held`).
pub open spec fn disposal_of<H, S>(facts: DisposalFacts<H, S>) -> Disposal<H, S> {
    match facts.held {
        Some(deadline) => Disposal::AwaitHeld(deadline),
        None => if (facts.tombstone_present || facts.has_final_retirement) && facts.has_fork_staging_writers {
            Disposal::AwaitForkStaging
        } else if facts.issued_instance {
            Disposal::AwaitHoldInstance
        } else if !facts.tombstone_present && !facts.has_final_retirement {
            retire_of(facts)
        } else if !facts.tombstone_present && facts.lineage_holds {
            Disposal::AwaitLineage
        } else if !facts.tombstone_present {
            if coverage_settled(facts) {
                Disposal::Retire { include_root_objects: false, tombstone_names_parent: true }
            } else {
                uncovered_of(facts)
            }
        } else if swept_clear(facts) {
            Disposal::Gone
        } else {
            Disposal::Sweep
        },
    }
}

/// What `reach_step` pushes: the ids of `successors[..upto]` not in `visited`, in order.
pub open spec fn pushed_ids(successors: Seq<u64>, visited: Seq<u64>, upto: int) -> Seq<u64>
    decreases upto,
{
    if upto <= 0 || upto > successors.len() {
        Seq::<u64>::empty()
    } else {
        let earlier = pushed_ids(successors, visited, upto - 1);
        if visited.contains(successors[upto - 1]) { earlier } else { earlier.push(successors[upto - 1]) }
    }
}

/// The frontier once `reach_step` pushed: the old frontier, then the unvisited successors.
pub open spec fn queued(frontier: Seq<u64>, successors: Seq<u64>, visited: Seq<u64>) -> Seq<u64> {
    frontier + pushed_ids(successors, visited, successors.len() as int)
}

/// One `reach_step`: it pushes only unvisited successors, then pops the queue down to the returned id, discarding only
/// visited ids; the returned id was unvisited and becomes visited, so it is returned at most once; `visited` only grows.
pub open spec fn reach_stepped(
    old_frontier: Seq<u64>, frontier: Seq<u64>, old_visited: Seq<u64>, visited: Seq<u64>, successors: Seq<u64>,
    out: Option<u64>,
) -> bool {
    &&& frontier.len() <= queued(old_frontier, successors, old_visited).len()
    &&& forall|k: int| 0 <= k < frontier.len()
        ==> #[trigger] frontier[k] == queued(old_frontier, successors, old_visited)[k]
    &&& forall|k: int| frontier.len() <= k < queued(old_frontier, successors, old_visited).len()
        ==> old_visited.contains(#[trigger] queued(old_frontier, successors, old_visited)[k])
            || out == Some(queued(old_frontier, successors, old_visited)[k])
    &&& match out {
        Some(id) => frontier.len() < queued(old_frontier, successors, old_visited).len()
            && queued(old_frontier, successors, old_visited)[frontier.len() as int] == id
            && !old_visited.contains(id) && visited == old_visited.push(id),
        None => frontier.len() == 0 && visited == old_visited,
    }
}

/// A declared loss is certified through its durable point, clamped to its volatile end.
pub open spec fn live_through_of(durable: int, end: int) -> int {
    if end <= durable { end } else { durable }
}

}

/// The retention hold still in force: only a drop's (`dropped_until`), released early by its tombstone or a
/// whole-database destroy, and otherwise only once a keeper-witnessed lower bound reaches the deadline (law 7): the
/// `logkeeper_law::witness_passed` instance on a floor-only witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == hold_until(dropped_until, tombstone_present, lineage_destroyed, witness_lower),
))]
pub fn retention_hold_step(
    dropped_until: Option<i64>, tombstone_present: bool, lineage_destroyed: bool, witness_lower: Option<i64>,
) -> Option<i64> {
    let until = dropped_until?;
    if tombstone_present || lineage_destroyed {
        return None;
    }
    match witness_lower {
        Some(lower) if lower >= until => None,
        _ => Some(until),
    }
}

/// A declared loss constructs an ending only with the successor its end names (law 8).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == successor,
))]
pub fn lost_step<S>(successor: Option<S>) -> Option<S> {
    successor
}

/// The first and last published roots and the start of the failover window.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct PublishedRoots {
    pub oldest: usize,
    pub newest: usize,
    pub previous: Option<usize>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: usize| i < end ==> #[trigger] call_requires(published, (i,)),
    ensures
        out matches Some(at) ==> at < end,
        forall|entries: Seq<bool>| end <= entries.len() && #[trigger] index_map(published, entries)
            ==> last_in(entries, end, out),
))]
fn latest_publication<P: Fn(usize) -> bool + Copy>(
    end: usize, published: P,
) -> Option<usize> {
    let mut i = end;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= end,
            forall|k: usize| k < end ==> #[trigger] call_requires(published, (k,)),
            forall|entries: Seq<bool>| end <= entries.len() && #[trigger] index_map(published, entries)
                ==> forall|k: int| i <= k < end ==> !#[trigger] entries[k],
        decreases i,
    ))]
    while i > 0 {
        i -= 1;
        if published(i) {
            return Some(i);
        }
    }
    None
}

/// Scan from the ends without copying the listing or reading its interior
/// once the first and the last two publications are known.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: usize| i < count ==> #[trigger] call_requires(published, (i,)),
    ensures
        out matches Some(roots) ==> roots.oldest <= roots.newest < count,
        forall|entries: Seq<bool>| count == entries.len() && #[trigger] index_map(published, entries)
            ==> publication_bounds(entries, out),
))]
pub(crate) fn published_roots<P: Fn(usize) -> bool + Copy>(
    count: usize, published: P,
) -> Option<PublishedRoots> {
    let newest = latest_publication(count, published)?;
    let previous = match latest_publication(newest, published) {
        Some(at) => Some(at),
        None => newest.checked_sub(1),
    };
    let mut oldest = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            oldest <= newest < count,
            forall|k: usize| k < count ==> #[trigger] call_requires(published, (k,)),
            forall|entries: Seq<bool>| count == entries.len() && #[trigger] index_map(published, entries) ==> {
                &&& last_in(entries, count, Some(newest))
                &&& match previous {
                    Some(p) => last_in(entries, newest, Some(p)) || (last_in(entries, newest, None) && newest > 0 && p + 1 == newest),
                    None => last_in(entries, newest, None) && newest == 0,
                }
                &&& forall|i: int| 0 <= i < oldest ==> !#[trigger] entries[i]
            },
        decreases newest - oldest,
    ))]
    while oldest < newest && !published(oldest) {
        oldest += 1;
    }
    Some(PublishedRoots { oldest, newest, previous })
}

/// Greatest timestamp at or below both the annex and reader lease that
/// the folded floor or the current unpinned window allows. In the absence of
/// a committed annex time only the unbounded lower endpoint is usable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        root_time_permitted(annex, folded, published, window, lease, out as int),
        forall|at: int| #[trigger] root_time_permitted(annex, folded, published, window, lease, at)
            <==> at <= out,
))]
pub fn root_restore_time(
    annex: Option<i64>, folded: i64, published: i64, window: Option<u128>, lease: i64,
) -> i64 {
    let unpinned = match window {
        None => folded,
        Some(width) => {
            let micros = if width > i64::MAX as u128 { i64::MAX as i128 } else { width as i128 };
            let lower = published as i128 - micros;
            if lower > folded as i128 { lower as i64 } else { folded }
        }
    };
    annex.unwrap_or(i64::MIN).min(unpinned).min(lease)
}

/// Coordinates of a listed checkpoint, independent of its physical position.
#[derive(Clone, Copy)]
pub(crate) struct RootPoint {
    pub birth_or_empty: bool,
    pub version: Option<u64>,
    pub time: Option<i64>,
}

#[derive(Clone, Copy)]
pub(crate) struct RestoreFloor {
    pub version: u64,
    pub time: Option<i64>,
    pub pin: Option<i64>,
    pub hold: Option<i64>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == time_covered(time, bound),
))]
fn within_time(time: Option<i64>, bound: Option<i64>) -> bool {
    match bound {
        None => true,
        Some(limit) => matches!(time, Some(t) if t <= limit),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covered_by(point, floor),
))]
pub(crate) fn below_restorable(point: RootPoint, floor: RestoreFloor) -> bool {
    point.birth_or_empty || (matches!(point.version, Some(v) if v <= floor.version)
        && within_time(point.time, floor.time)
        && within_time(point.time, floor.pin)
        && within_time(point.time, floor.hold))
}

/// Find the last usable restore basis at or below all four bounds.
/// A non-birth checkpoint without publication evidence can supply a basis
/// only before the oldest known publication and without an upload claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|i: usize| i <= roots.newest ==> #[trigger] call_requires(point_at, (i,)),
        forall|i: usize| i <= roots.newest ==> #[trigger] call_requires(published, (i,)),
        forall|i: usize| i <= roots.newest ==> #[trigger] call_requires(inspect, (i,)),
    ensures
        forall|points: Seq<RootPoint>, publications: Seq<bool>, holds: Seq<RootHolds>|
            publication_bounds(publications, Some(roots))
            && points.len() == publications.len() == holds.len()
            && #[trigger] index_map(point_at, points)
            && #[trigger] index_map(published, publications)
            && #[trigger] index_map(inspect, holds)
            ==> latest_anchor(points, publications, holds, roots, floor, out),
))]
pub(crate) fn restore_anchor<H: Fn(usize) -> RootPoint, P: Fn(usize) -> bool, C: Fn(usize) -> RootHolds>(
    roots: PublishedRoots, floor: RestoreFloor, point_at: H, published: P, inspect: C,
) -> Option<usize> {
    let mut i = roots.newest;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= roots.newest,
            forall|k: usize| k <= roots.newest ==> #[trigger] call_requires(point_at, (k,)),
            forall|k: usize| k <= roots.newest ==> #[trigger] call_requires(published, (k,)),
            forall|k: usize| k <= roots.newest ==> #[trigger] call_requires(inspect, (k,)),
            forall|points: Seq<RootPoint>, publications: Seq<bool>, holds: Seq<RootHolds>|
                publication_bounds(publications, Some(roots))
                && points.len() == publications.len() == holds.len()
                && #[trigger] index_map(point_at, points)
                && #[trigger] index_map(published, publications)
                && #[trigger] index_map(inspect, holds)
                ==> forall|k: int| #[trigger] candidate(points, publications, holds, roots, floor, k) ==> k <= i,
        decreases i,
    ))]
    loop {
        let point = point_at(i);
        if below_restorable(point, floor) && (point.birth_or_empty || published(i)
            || (i < roots.oldest && !inspect(i).claimed))
        {
            return Some(i);
        }
        if i == 0 {
            return None;
        }
        i -= 1;
    }
}

/// A single root object in the ordered listing can have several protections.
/// The verdict records the first applicable reason.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RootDecision {
    NewestRoot,
    PreviousRoot,
    AboveNewestRoot,
    RegisteredRoot,
    ForkEdge,
    BirthReference,
    Pinned,
    LiveClaim,
    RestorableFloor,
    ScopedHold,
    Delete,
}

/// Return the key of a ranked entry exactly when its decision authorizes retirement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if entry.1 is Delete { Some(entry.0) } else { None },
))]
pub fn root_deletion_key<K>(entry: (K, RootDecision)) -> Option<K> {
    if matches!(entry.1, RootDecision::Delete) { Some(entry.0) } else { None }
}

/// Common recovery obligations for one ranking pass.
#[derive(Clone, Copy)]
pub(crate) struct RootRetention {
    pub published: Option<PublishedRoots>,
    pub anchor: Option<usize>,
    pub floor: RestoreFloor,
    /// The selected newest's physical position when it is the checked replacement basis.
    pub superseding: Option<u64>,
}

/// Independent evidence specific to one candidate's identity and key.
#[derive(Clone, Copy)]
pub(crate) struct RootHolds {
    pub registered: bool,
    pub fork: bool,
    pub birth: bool,
    pub claimed: bool,
}

/// One listed object's relation to the caller's checked replacement.
/// `basis`: it carries the checked basis publication. `materialized_birth`:
/// it is the inherited birth root the replacement materialized.
/// Both are inert unless the scan selects the basis as its newest.
#[derive(Clone, Copy)]
pub(crate) struct Replacement {
    pub basis: bool,
    pub materialized_birth: bool,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(inspect, (index,)),
    ensures
        forall|holds: Seq<RootHolds>| index < holds.len() && #[trigger] index_map(inspect, holds) ==> {
            &&& (out is Delete) == root_may_retire(policy, index, point, through, mark, holds[index as int])
            &&& out == root_reason(policy, index, point, through, mark, holds[index as int])
        },
))]
pub(crate) fn rank_root<H: Fn(usize) -> RootHolds>(
    policy: RootRetention, index: usize, point: RootPoint, through: u64, mark: Replacement,
    inspect: H,
) -> RootDecision {
    let superseded = match policy.superseding {
        None => false,
        Some(_) if point.birth_or_empty => mark.materialized_birth,
        Some(position) => through < position,
    };
    let Some(window) = policy.published else { return RootDecision::AboveNewestRoot };
    if index >= window.newest {
        return if index == window.newest { RootDecision::NewestRoot } else { RootDecision::AboveNewestRoot };
    }
    if !superseded && matches!(window.previous, Some(p) if p <= index) {
        return RootDecision::PreviousRoot;
    }

    let holds = inspect(index);
    if holds.registered {
        return RootDecision::RegisteredRoot;
    }
    if holds.fork {
        return RootDecision::ForkEdge;
    }
    if holds.birth {
        return RootDecision::BirthReference;
    }
    if holds.claimed {
        return RootDecision::LiveClaim;
    }
    if !superseded {
        if matches!(policy.anchor, Some(anchor) if anchor == index) {
            return RootDecision::RestorableFloor;
        }
        if !below_restorable(point, policy.floor) {
            if matches!((point.time, policy.floor.hold), (Some(t), Some(hold)) if t > hold) {
                return RootDecision::ScopedHold;
            }
            if matches!((point.time, policy.floor.pin), (Some(t), Some(pin)) if t > pin) {
                return RootDecision::Pinned;
            }
            return RootDecision::RestorableFloor;
        }
    }
    RootDecision::Delete
}

/// Rank all entries under one recovery policy. Both scans and each verdict use
/// the same projections. Independent holds remain lazy for the failover window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|i: usize| i < count ==> #[trigger] call_requires(is_published, (i,)),
        forall|i: usize| i < count ==> #[trigger] call_requires(point_at, (i,)),
        forall|i: usize| i < count ==> #[trigger] call_requires(inspect, (i,)),
        forall|i: usize| i < count ==> #[trigger] call_requires(object_at, (i,)),
    ensures
        out@.len() == count,
        forall|listing: RootListing<K>| #[trigger] lists(count as nat, is_published, point_at, inspect, object_at, listing) ==>
            exists|policy: RootRetention| #[trigger] selected_policy(listing, floor, policy)
                && ranked_prefix(listing, policy, out@),
))]
pub(crate) fn rank_roots<K, P, H, C, O>(
    count: usize, floor: RestoreFloor,
    is_published: P, point_at: H, inspect: C, object_at: O,
) -> Vec<(K, RootDecision)>
where
    P: Fn(usize) -> bool + Copy,
    H: Fn(usize) -> RootPoint + Copy,
    C: Fn(usize) -> RootHolds + Copy,
    O: Fn(usize) -> (K, u64, Replacement),
{
    let published = published_roots(count, is_published);
    let anchor = match published {
        None => None,
        Some(roots) => restore_anchor(roots, floor, point_at, is_published, inspect),
    };
    // A basis checked against any other publication (a later one, or another
    // root at a tied position) supersedes nothing.
    let superseding = match published {
        None => None,
        Some(roots) => {
            let (_, through, mark) = object_at(roots.newest);
            if mark.basis { Some(through) } else { None }
        }
    };
    let policy = RootRetention { published, anchor, floor, superseding };
    let mut decisions = Vec::with_capacity(count);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            decisions@.len() <= count,
            forall|i: usize| i < count ==> #[trigger] call_requires(is_published, (i,)),
            forall|i: usize| i < count ==> #[trigger] call_requires(point_at, (i,)),
            forall|i: usize| i < count ==> #[trigger] call_requires(inspect, (i,)),
            forall|i: usize| i < count ==> #[trigger] call_requires(object_at, (i,)),
            forall|listing: RootListing<K>| #[trigger] lists(count as nat, is_published, point_at, inspect, object_at, listing) ==>
                selected_policy(listing, floor, policy) && ranked_prefix(listing, policy, decisions@),
        decreases count - decisions@.len(),
    ))]
    while decisions.len() < count {
        let i = decisions.len();
        let (key, through, mark) = object_at(i);
        let decision = rank_root(policy, i, point_at(i), through, mark, inspect);
        decisions.push((key, decision));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|listing: RootListing<K>| #[trigger] lists(count as nat, is_published, point_at, inspect, object_at, listing)
            implies exists|p: RootRetention| #[trigger] selected_policy(listing, floor, p)
                && ranked_prefix(listing, p, decisions@) by {
            assert(selected_policy(listing, floor, policy) && ranked_prefix(listing, policy, decisions@));
        }
    }
    decisions
}

/// What holds one upload claim, as the collectability rule sees it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ClaimStep {
    /// A writer epoch's upload.
    WriterEpoch(u64),
    /// An erase job's upload; `active` while its erase is still listed.
    EraseJob { active: bool },
    /// A log-tail or rewrite upload, which only the database's end releases.
    Held,
}

/// Whether one claim no longer protects its object: the database ended, its writer epoch is older than the
/// registered one (epoch zero, a fork child's birth, only once the child has a live root of its own), or its erase
/// left the ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == claim_released(ended, claimant, registered_epoch, has_live_roots),
))]
pub fn claim_collectable_step(ended: bool, claimant: ClaimStep, registered_epoch: u64, has_live_roots: bool) -> bool {
    if ended {
        return true;
    }
    match claimant {
        ClaimStep::WriterEpoch(0) => has_live_roots && 0 < registered_epoch,
        ClaimStep::WriterEpoch(epoch) => epoch < registered_epoch,
        ClaimStep::EraseJob { active } => !active,
        ClaimStep::Held => false,
    }
}

/// What an upload holds, as far as its claim or its name says.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UploadContent {
    /// The database through this version. Zero names none: the content can reach a record that was under way.
    Version(u64),
    /// A root object, named for the log position that it covers.
    Root(u64),
}

/// One upload of a writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct UploadStep {
    pub epoch: u64,
    pub content: UploadContent,
    /// The end of its lease, in keeper time. Zero is an upload without a lease, which holds no row.
    pub expires: u64,
}

/// What the newest published root of a database covers, as far as it was read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RootReach {
    pub at: u64,
    /// The version of `at`, on the version line that the database was born with.
    pub version: Option<u64>,
    /// The newest keeper time that a record at or below `at` carries. The record was made after that time.
    pub witnessed: Option<u64>,
}

/// Every record of a writer epoch below `below` lies at or below the position `through`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TenuresEnded {
    pub below: u64,
    pub through: u64,
}

/// Whether the newest published root covers everything that an upload can hold. The log can lose its tail before the end of
/// the database is declared, so until then an upload can be the only copy of an acknowledged commit. A published root stays
/// true, and a reading of the keepers does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == upload_covered(upload, root, ended),
))]
pub fn upload_covered_step(upload: UploadStep, root: Option<RootReach>, ended: Option<TenuresEnded>) -> bool {
    if upload.expires == 0 {
        return true;
    }
    match root {
        None => false,
        Some(root) => {
            let named = match upload.content {
                UploadContent::Root(at) => at <= root.at,
                UploadContent::Version(0) => match root.witnessed { Some(lower) => upload.expires <= lower, None => false },
                UploadContent::Version(version) => match root.version { Some(covered) => version <= covered, None => false },
            };
            named || match ended {
                Some(tenures) => upload.epoch < tenures.below && tenures.through <= root.at,
                None => false,
            }
        }
    }
}

/// One candidate object's removal verdict; `R` names the reader that reaches it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Removal<R> {
    KeepUnknownCoverage,
    KeepUnsettledRetirement,
    KeepReached(R),
    KeepLiveClaim,
    Delete,
}

/// Decides one candidate in the kernel's order: uncertified coverage keeps, then a root before the retirement's
/// position, then a reader, then an unrooted log tail or a live claim; only then is it deleted (laws 1 and 5). The
/// caller asks for `reached` only once coverage is known and the retirement is settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == removal_of(coverage_known, unsettled, reached, unrooted_tail, live_claim),
))]
pub fn removal_step<R>(
    coverage_known: bool, unsettled: bool, reached: Option<R>, unrooted_tail: bool, live_claim: bool,
) -> Removal<R> {
    if !coverage_known {
        return Removal::KeepUnknownCoverage;
    }
    if unsettled {
        return Removal::KeepUnsettledRetirement;
    }
    if let Some(reader) = reached {
        return Removal::KeepReached(reader);
    }
    if unrooted_tail || live_claim {
        return Removal::KeepLiveClaim;
    }
    Removal::Delete
}

/// Whether the walk has already visited `id`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == visited@.contains(id),
))]
pub fn is_visited(visited: &[u64], id: u64) -> bool {
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= visited@.len(),
            forall|k: int| 0 <= k < index ==> #[trigger] visited@[k] != id,
        decreases visited@.len() - index,
    ))]
    while index < visited.len() {
        if visited[index] == id {
            return true;
        }
        index += 1;
    }
    false
}

/// One step of reachability's frontier / visited-set walk over integer ids (laws 1 and 8): pushes the previous
/// member's sharing neighbours that are not yet visited, then pops the frontier until an unvisited id, marks it
/// visited and returns it; `None` once the frontier is empty. Every id is returned at most once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures reach_stepped(old(frontier)@, final(frontier)@, old(visited)@, final(visited)@, successors@, out),
))]
pub fn reach_step(frontier: &mut Vec<u64>, visited: &mut Vec<u64>, successors: &[u64]) -> Option<u64> {
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= successors@.len(),
            visited@ == old(visited)@,
            frontier@ =~= old(frontier)@ + pushed_ids(successors@, old(visited)@, index as int),
        decreases successors@.len() - index,
    ))]
    while index < successors.len() {
        if !is_visited(visited, successors[index]) {
            frontier.push(successors[index]);
        }
        index += 1;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            visited@ == old(visited)@,
            frontier@.len() <= queued(old(frontier)@, successors@, old(visited)@).len(),
            forall|k: int| 0 <= k < frontier@.len()
                ==> #[trigger] frontier@[k] == queued(old(frontier)@, successors@, old(visited)@)[k],
            forall|k: int| frontier@.len() <= k < queued(old(frontier)@, successors@, old(visited)@).len()
                ==> old(visited)@.contains(#[trigger] queued(old(frontier)@, successors@, old(visited)@)[k]),
        decreases frontier@.len(),
    ))]
    loop {
        match frontier.pop() {
            Some(next) => {
                if !is_visited(visited, next) {
                    visited.push(next);
                    return Some(next);
                }
            }
            None => return None,
        }
    }
}

/// The highest generation a declared loss must have certified: its durable point, which its checked loss evidence
/// names, never past its volatile end. Generations above it will never be certified and are dead by that evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == live_through_of(durable as int, end as int),
))]
pub fn loss_live_through(durable: u64, end: u64) -> u64 {
    if durable < end { durable } else { end }
}

/// A checked ending's kind; `S` names a declared loss's successor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EndingStep<S> {
    Dropped,
    Lost(S),
    Unborn,
    UnsealedFork { end_position: u64, inherited_cut: u64 },
}

/// Only an unborn database and an unsealed fork that ended at its inherited cut skip coverage (law 6).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == skips_coverage(*ending),
))]
pub fn skips_coverage_step<S>(ending: &EndingStep<S>) -> bool {
    match ending {
        EndingStep::Unborn => true,
        EndingStep::UnsealedFork { end_position, inherited_cut } => end_position == inherited_cut,
        EndingStep::Dropped | EndingStep::Lost(_) => false,
    }
}

/// Who else of the ended database's fork family can still read, from the family's permanent register.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FamilyReaders {
    /// The register was not read whole, or does not list the database.
    Unknown,
    /// Every other member is itself admitted to disposal.
    Nobody,
    Living,
}

/// What allows a drop to finish although part of its range is not certified.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct UnreadFacts {
    /// The incident naming the uncovered range is durable. If part of the range can never be read, so is the flag of every
    /// living reader.
    pub recorded: bool,
    /// The drop's order carried a decision that no legal hold applies, and the masking mark is closed.
    pub no_hold: bool,
    /// No hold acknowledged after that decision was read can cover the database ([`later_holds_step`]).
    pub hold_current: bool,
    pub readers: FamilyReaders,
    /// Each uncovered generation that was asked about was read whole and owes no erase, is proven unreadable for good, or was
    /// never this log's. With a living reader all of them are asked about. Without one only those of the last segment are, which
    /// this pass could have certified, and one that still opens is not accounted for.
    pub accounted: bool,
}

/// Whether a legal hold acknowledged after the decision that a drop's order carries can cover the dropped database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LaterHolds {
    /// It can, or nothing is known.
    Possible,
    /// The database is an original, and its order names a writer epoch. The premise is about the owner of the holds, and
    /// nothing here checks it. The read saw every hold committed before it that covers the dropped database. No hold that
    /// covers that database can be committed after the read, unless no attempt of this drop order is ever sent. Bijection
    /// meets it with a frozen writer when an installation retires, and with the closing record for the members of a lost
    /// ledger's lineage. The epoch does not show the premise, but a frozen writer needs it: `drop_selected` refuses the drop
    /// if that writer was resumed or replaced ([`drop_writer_step`]). Every order must name one, and one without it would
    /// arrive also after a live writer committed a hold.
    ClosedBeforeOrder,
    /// The database is a branch, and its original recorded the end of the branch before the drop was ordered. A hold placed
    /// after that record does not cover the branch, and one placed before it stops the record. This excuses the wait for
    /// later holds, so the drop is safe only if Bijection's recorded end is: it states that as its law `BranchEnd.order`.
    BranchEndedFirst,
    /// The database is a branch, and the original it was forked from was dropped under the same hold decision over a frozen
    /// writer. RTDB's own records show that drop, and nothing can commit in the original after it. The rest is a premise about
    /// the owner of the holds, and nothing here checks it. It places a hold only by a commit of the original and refuses one in
    /// a branch and in what continues a lost branch, whose holds are copies of the original's. It decided after it froze the
    /// original, over the whole list of holds there. A release was signed over every hold that still stood. No copy of the original in another cell takes a hold that covers this branch.
    /// A database that takes holds of its own can be forked like a branch: Bijection's Copy is the original of another
    /// installation. The same decision tells them apart ([`HoldRuling`]), because a Copy is decided over a list of its own.
    OriginalDroppedFirst,
    /// The disposal was admitted under one of the three answers above, and is not judged again.
    SettledAtAdmission,
}

/// The branch that a drop's order says had ended, and the database that recorded the end.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EndedBranch {
    pub branch: u128,
    pub original: u128,
}

/// Which read of which list of holds a decision rests on. The orders of an original and of its branches carry one decision, so
/// equal rulings mean one owner and one read. The fence is no part of it: each database has a suspension of its own.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HoldRuling {
    /// No hold stood at `position` of the database `ledger`.
    NoneStands { ledger: u128, position: u64 },
    /// The two halves of the digest of the statement that released the holds.
    Released { high: u128, low: u128 },
}

/// The recorded drop of the database that a branch was forked from, and where that database comes from.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct DroppedOriginal {
    pub database: u128,
    /// As in [`HoldOrigin`]. The original founded its own family.
    pub founder: Option<u128>,
    pub parent: Option<u128>,
    pub ruling: HoldRuling,
    /// The writer epoch that its order named, and the fence of the suspension that its decision was taken over. A quarantined
    /// database has no suspension, and then nothing says that its writer was frozen.
    pub writer_epoch: Option<u64>,
    pub fence: Option<u64>,
}

/// Where a dropped database comes from, by RTDB's own records, and the branch that its order says had ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct HoldOrigin {
    pub database: u128,
    /// The founder of its family that its birth record names. `None` if the record is missing or unreadable.
    pub founder: Option<u128>,
    /// The database that its lineage says its line was forked from. The successor of a declared loss continues the line of the
    /// lost database.
    pub parent: Option<u128>,
    pub ended: Option<EndedBranch>,
    /// The writer epoch that the order names. The drop was refused if it had moved ([`drop_writer_step`]).
    pub writer_epoch: Option<u64>,
    pub ruling: Option<HoldRuling>,
    /// The drop of `parent`. `None` if that database was not dropped, or if anything about it cannot be read.
    pub original: Option<DroppedOriginal>,
    /// RTDB's lineage shows that this database is the one that the owner of the holds listed for the decision, or continues it
    /// after declared losses. `false` if the lineage cannot be read or the order lists nothing.
    pub listed: bool,
}

/// Whether the drop of `original` settles that no hold can follow the order of a branch of `parent`. A branch of a branch, of the
/// successor of a lost original or of an imported family does not have the founder of its family as its parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == original_dropped_first_of(parent, founder, ruling, *original),
))]
pub fn original_dropped_first(parent: u128, founder: u128, ruling: HoldRuling, original: &DroppedOriginal) -> bool {
    if original.database != parent {
        return false;
    }
    if founder != parent {
        return false;
    }
    let own = match original.founder {
        Some(own) => own == parent,
        None => false,
    };
    if !own {
        return false;
    }
    if matches!(original.parent, Some(_)) {
        return false;
    }
    if matches!(original.writer_epoch, None) {
        return false;
    }
    if matches!(original.fence, None) {
        return false;
    }
    match (ruling, original.ruling) {
        (HoldRuling::NoneStands { ledger, position }, HoldRuling::NoneStands { ledger: read, position: at }) =>
            ledger == read && position == at,
        (HoldRuling::Released { high, low }, HoldRuling::Released { high: first, low: second }) => high == first && low == second,
        (HoldRuling::NoneStands { .. }, HoldRuling::Released { .. }) | (HoldRuling::Released { .. }, HoldRuling::NoneStands { .. }) => false,
    }
}

/// The one decision that the hold decision of a drop's order is still true. A missing answer means that it may not be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == later_holds_of(*origin),
))]
pub fn later_holds_step(origin: &HoldOrigin) -> LaterHolds {
    if !origin.listed {
        return LaterHolds::Possible;
    }
    match (origin.ended, origin.parent, origin.founder, origin.writer_epoch) {
        (Some(ended), Some(parent), _, _) => {
            if ended.branch == origin.database && ended.original == parent {
                LaterHolds::BranchEndedFirst
            } else {
                LaterHolds::Possible
            }
        }
        (None, None, Some(founder), Some(_)) => {
            if founder == origin.database {
                LaterHolds::ClosedBeforeOrder
            } else {
                LaterHolds::Possible
            }
        }
        (None, Some(parent), Some(founder), Some(_)) => match (origin.ruling, origin.original) {
            (Some(ruling), Some(original)) => {
                if original_dropped_first(parent, founder, ruling, &original) {
                    LaterHolds::OriginalDroppedFirst
                } else {
                    LaterHolds::Possible
                }
            }
            _ => LaterHolds::Possible,
        },
        _ => LaterHolds::Possible,
    }
}

/// Whether the writer epoch that a drop's order names is still the last one that could commit. `current` is the epoch of the
/// head the drop ends, and `suspended` the one its suspension froze. A suspension parks the head, and each erase during it
/// seats a writer again. Both move the head's epoch and admit no other commit, so the frozen epoch stays good until a resume.
///
/// A head that is only parked is not frozen: a wake seats a writer again, that writer commits a hold, and a later suspension
/// may name the older epoch ([`suspend_writer_step`]). So the epoch of the head counts only if `barred`, when nothing can
/// suspend it: it is quarantined, or it has no version left for a park.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == drop_writer_of(named, current, suspended, barred),
))]
pub fn drop_writer_step(named: u64, current: u64, suspended: Option<u64>, barred: bool) -> bool {
    if barred && named == current {
        return true;
    }
    match suspended {
        Some(epoch) => epoch == named,
        None => false,
    }
}

/// Whether the hold decision of a drop's order was taken over the suspension that stands. `told` is the fence that the decision
/// carries, `fence` the one that the suspension keeps, also over erases. `read` is where the holds were read, if that was the
/// dropped database: a position below the fence can miss a hold. A position of another database says nothing here.
///
/// The epoch alone lets a decision from an earlier suspension through, if its order names the new epoch. An issuer that reads
/// the holds first and copies the fence afterwards still passes: only who may order a drop stops that one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == drop_fence_of(told, read, fence, barred),
))]
pub fn drop_fence_step(told: Option<u64>, read: Option<u64>, fence: Option<u64>, barred: bool) -> bool {
    let Some(told) = told else {
        return barred;
    };
    match (fence, read) {
        (Some(fence), Some(read)) => fence == told && told <= read,
        (Some(fence), None) => fence == told,
        (None, _) => false,
    }
}

/// What a suspension that names a writer epoch does.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SuspendWriter {
    /// It freezes the head as it is now, whichever writer sealed it last.
    Frozen,
    /// No writer of this database has had the epoch yet.
    Newer,
    /// A resume retired the epoch, and with it every suspension that names it.
    Retired,
}

/// Whether a suspension may name `named` over a head whose writer epoch is `current`. `retired` is the highest epoch that a
/// resume retired. A park and a wake move the head's epoch, and whoever suspends learns that only from a refusal, so an older
/// epoch is good until a resume retires it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == suspend_writer_of(named, current, retired),
))]
pub fn suspend_writer_step(named: u64, current: u64, retired: u64) -> SuspendWriter {
    if named <= retired {
        SuspendWriter::Retired
    } else if current < named {
        SuspendWriter::Newer
    } else {
        SuspendWriter::Frozen
    }
}

/// What the uncovered range of an ended database allows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnreadStep {
    Keep,
    Record,
    Excused,
}

/// The one decision that an uncovered range no longer keeps a dropped database. An unknown answer always keeps it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unread_of(*facts),
))]
pub fn unread_step<H, S>(facts: &DisposalFacts<H, S>) -> UnreadStep {
    if !matches!(facts.ending, EndingStep::Dropped) {
        return UnreadStep::Keep;
    }
    if !facts.unread.no_hold {
        return UnreadStep::Keep;
    }
    if !facts.unread.hold_current {
        return UnreadStep::Keep;
    }
    if facts.has_fork_staging_writers {
        return UnreadStep::Keep;
    }
    if matches!(facts.unread.readers, FamilyReaders::Unknown) {
        return UnreadStep::Keep;
    }
    if !facts.unread.accounted {
        return UnreadStep::Keep;
    }
    if !facts.unread.recorded {
        return UnreadStep::Record;
    }
    UnreadStep::Excused
}

/// What is known, before its masking mark closes, about the erase that an ended log may still owe its relatives.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct OwedFacts {
    pub readers: FamilyReaders,
    /// A masking record stands above the newest stored root. A writer publishes every erase below a root before the root.
    pub masked: bool,
    /// The log was replayed to its end, and the newest erase in it is published. No older one can be owed.
    pub published: bool,
    /// Every position above the newest root opened, and none holds an unpublished erase.
    pub opened_clear: bool,
    /// The erase can never be published: a part of the range or the mark itself is proven lost. A refusal, of any kind, is no
    /// such proof.
    pub impossible: bool,
    /// Every living reader carries the flag of that erase, and the incident is stored.
    pub recorded: bool,
}

/// What the masking mark of an ended database may do.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OwedStep {
    Close,
    Record,
    Wait,
}

/// The one decision that the masking mark of an ended database closes. After it no erase of the database reaches anybody.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == owed_of(*facts),
))]
pub fn owed_step(facts: &OwedFacts) -> OwedStep {
    if matches!(facts.readers, FamilyReaders::Nobody) || !facts.masked {
        return OwedStep::Close;
    }
    if facts.published || facts.opened_clear {
        return OwedStep::Close;
    }
    if !facts.impossible {
        return OwedStep::Wait;
    }
    if matches!(facts.readers, FamilyReaders::Unknown) {
        return OwedStep::Wait;
    }
    if !facts.recorded {
        return OwedStep::Record;
    }
    OwedStep::Close
}

/// The fresh evidence one disposal pass decides on; `H` is an active retention hold's deadline.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct DisposalFacts<H, S> {
    pub ending: EndingStep<S>,
    pub held: Option<H>,
    pub successor_rooted_or_ended: bool,
    pub coverage_known: bool,
    pub has_root_objects: bool,
    pub has_root_register: bool,
    pub has_final_retirement: bool,
    pub tombstone_present: bool,
    pub has_fork_staging_writers: bool,
    pub lineage_holds: bool,
    pub inventory_empty: bool,
    /// The family's fence slot still holds a legal-hold or publication instance this database issued.
    pub issued_instance: bool,
    pub unread: UnreadFacts,
}

/// One ended database's next disposal step.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Disposal<H, S> {
    AwaitHeld(H),
    AwaitSuccessor(S),
    AwaitCoverage,
    AwaitForkStaging,
    AwaitLineage,
    AwaitHoldInstance,
    /// Record the incident and flag the living readers. Nothing may be destroyed before that is durable.
    RecordUnread,
    /// Write the final retirement (with the root objects for a loss) and the tombstone, naming the parent unless a
    /// loss still has lineage holds.
    Retire { include_root_objects: bool, tombstone_names_parent: bool },
    Sweep,
    Gone,
}

/// The disposal gate (laws 3, 5, 6, 7), the one owner of "may this database be destroyed now". A retention hold awaits,
/// and so does a hold instance the database issued; before any sweep one retire step serves every ending, after its
/// successor and its settled coverage ([`unread_step`] judges an uncovered range); then the sweep runs until
/// every prefix, register, root object, erase record and lineage hold is clear, and only then is it gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disposal_of(facts),
))]
pub fn disposal_step<H, S>(facts: DisposalFacts<H, S>) -> Disposal<H, S> {
    if let Some(until) = facts.held {
        return Disposal::AwaitHeld(until);
    }
    let skips_coverage = skips_coverage_step(&facts.ending);
    if (facts.tombstone_present || facts.has_final_retirement) && facts.has_fork_staging_writers {
        return Disposal::AwaitForkStaging;
    }
    if facts.issued_instance {
        return Disposal::AwaitHoldInstance;
    }
    let unread = unread_step(&facts);
    let excused = matches!(unread, UnreadStep::Excused);
    if !facts.tombstone_present {
        let is_loss = !facts.has_final_retirement && matches!(facts.ending, EndingStep::Lost(_));
        // A durable retirement has already checked its successor and taken its roots.
        // Only the deferred tombstone still needs permission to name the parent.
        if facts.has_final_retirement {
            if facts.lineage_holds {
                return Disposal::AwaitLineage;
            }
        } else if let EndingStep::Lost(successor) = facts.ending {
            if !facts.successor_rooted_or_ended {
                return Disposal::AwaitSuccessor(successor);
            }
        }
        if !skips_coverage && !facts.coverage_known && !excused {
            if matches!(unread, UnreadStep::Record) {
                return Disposal::RecordUnread;
            }
            return Disposal::AwaitCoverage;
        }
        return Disposal::Retire {
            include_root_objects: is_loss,
            tombstone_names_parent: !(is_loss && facts.lineage_holds),
        };
    }
    let swept = (facts.coverage_known || skips_coverage || excused)
        && !facts.has_root_objects
        && !facts.has_root_register
        && !facts.lineage_holds
        && facts.inventory_empty;
    if !swept {
        return Disposal::Sweep;
    }
    Disposal::Gone
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts(ending: EndingStep<u8>) -> DisposalFacts<i64, u8> {
        DisposalFacts {
            ending,
            held: None,
            successor_rooted_or_ended: true,
            coverage_known: true,
            has_root_objects: true,
            has_root_register: true,
            has_final_retirement: false,
            tombstone_present: false,
            has_fork_staging_writers: false,
            lineage_holds: false,
            inventory_empty: false,
            issued_instance: false,
            unread: UnreadFacts { recorded: false, no_hold: false, hold_current: false, readers: FamilyReaders::Unknown, accounted: false },
        }
    }

    const EXCUSED: UnreadFacts =
        UnreadFacts { recorded: true, no_hold: true, hold_current: true, readers: FamilyReaders::Living, accounted: true };

    #[test]
    fn a_drop_names_the_writer_that_the_suspension_froze() {
        assert!(!drop_writer_step(4, 4, None, false), "a parked head can be seated again");
        assert!(drop_writer_step(4, 5, Some(4), false), "the suspension parked the head");
        assert!(drop_writer_step(4, 9, Some(4), false), "erases seated the suspended database again");
        assert!(!drop_writer_step(9, 9, Some(4), false), "nobody froze the epoch of an erase");
        assert!(!drop_writer_step(4, 12, Some(10), false), "it was resumed and suspended again");
        assert!(drop_writer_step(4, 4, None, true), "nothing can suspend a quarantined head");
        assert!(drop_writer_step(4, 9, Some(4), true), "it was quarantined while suspended");
        assert!(!drop_writer_step(4, 5, None, true));
    }

    #[test]
    fn a_hold_decision_belongs_to_the_suspension_that_stands() {
        assert!(drop_fence_step(Some(40), None, Some(40), false), "the holds were read in the custody ledger");
        assert!(!drop_fence_step(Some(30), None, Some(40), false), "it was resumed since, and a hold can lie between");
        assert!(!drop_fence_step(None, None, Some(40), false), "the decision says nothing about a suspension");
        assert!(!drop_fence_step(Some(40), None, None, false), "no suspension stands");
        assert!(drop_fence_step(Some(40), Some(40), Some(40), false));
        assert!(!drop_fence_step(Some(40), Some(39), Some(40), false), "the read can have missed the last commit");
        assert!(drop_fence_step(None, None, None, true), "nothing can suspend a quarantined head");
        assert!(drop_fence_step(Some(40), None, Some(40), true), "it was quarantined while suspended");
        assert!(!drop_fence_step(Some(30), None, Some(40), true));
    }

    #[test]
    fn a_suspension_names_any_writer_that_no_resume_retired() {
        assert_eq!(suspend_writer_step(4, 4, 0), SuspendWriter::Frozen);
        assert_eq!(suspend_writer_step(4, 9, 3), SuspendWriter::Frozen, "it was parked and woken since");
        assert_eq!(suspend_writer_step(5, 4, 0), SuspendWriter::Newer);
        assert_eq!(suspend_writer_step(4, 9, 4), SuspendWriter::Retired);
        assert_eq!(suspend_writer_step(0, 9, 0), SuspendWriter::Retired, "no writer has epoch zero");
    }

    #[test]
    fn an_order_stays_true_only_for_an_original_or_for_the_branch_whose_end_it_names() {
        let original = HoldOrigin { database: 1, founder: Some(1), parent: None, ended: None, writer_epoch: Some(3), ruling: None, original: None, listed: true };
        assert_eq!(later_holds_step(&original), LaterHolds::ClosedBeforeOrder);
        assert_eq!(later_holds_step(&HoldOrigin { writer_epoch: None, ..original }), LaterHolds::Possible,
            "the live writer can commit a hold before an order that names no writer arrives");
        assert_eq!(later_holds_step(&HoldOrigin { founder: None, ..original }), LaterHolds::Possible, "no birth record");
        assert_eq!(later_holds_step(&HoldOrigin { listed: false, ..original }), LaterHolds::Possible, "the decision was taken for another database");
        assert_eq!(later_holds_step(&HoldOrigin { founder: Some(9), ..original }), LaterHolds::Possible, "another founder");
        assert_eq!(later_holds_step(&HoldOrigin { ended: Some(EndedBranch { branch: 1, original: 1 }), ..original }), LaterHolds::Possible,
            "an original has no parent that could record its end");

        let branch = HoldOrigin { database: 2, founder: Some(1), parent: Some(1), ended: None, writer_epoch: Some(3), ruling: None, original: None, listed: true };
        let ended = |branch, original| Some(EndedBranch { branch, original });
        assert_eq!(later_holds_step(&branch), LaterHolds::Possible, "a hold can follow the order of a branch");
        assert_eq!(later_holds_step(&HoldOrigin { ended: ended(2, 1), ..branch }), LaterHolds::BranchEndedFirst);
        assert_eq!(later_holds_step(&HoldOrigin { ended: ended(2, 1), writer_epoch: None, ..branch }), LaterHolds::BranchEndedFirst,
            "the end was recorded in another database, so the branch's own writer does not matter");
        assert_eq!(later_holds_step(&HoldOrigin { ended: ended(3, 1), ..branch }), LaterHolds::Possible, "the end of a sibling");
        assert_eq!(later_holds_step(&HoldOrigin { ended: ended(2, 9), ..branch }), LaterHolds::Possible, "not recorded in its parent");
        assert_eq!(later_holds_step(&HoldOrigin { parent: None, ended: ended(2, 1), ..branch }), LaterHolds::Possible, "no known parent");
    }

    #[test]
    fn the_drop_of_its_original_settles_a_branch_only_under_the_same_decision_and_a_frozen_writer() {
        let none_stands = HoldRuling::NoneStands { ledger: 8, position: 5 };
        let dropped = DroppedOriginal { database: 1, founder: Some(1), parent: None, ruling: none_stands, writer_epoch: Some(3), fence: Some(7) };
        let branch = HoldOrigin {
            database: 2, founder: Some(1), parent: Some(1), ended: None, writer_epoch: Some(4), ruling: Some(none_stands), original: Some(dropped),
            listed: true,
        };
        assert_eq!(later_holds_step(&branch), LaterHolds::OriginalDroppedFirst);
        let released = HoldRuling::Released { high: 6, low: 9 };
        let under = |own, original| HoldOrigin { ruling: Some(own), original: Some(DroppedOriginal { ruling: original, ..dropped }), ..branch };
        assert_eq!(later_holds_step(&under(released, released)), LaterHolds::OriginalDroppedFirst);
        for (own, original, why) in [
            (HoldRuling::NoneStands { ledger: 9, position: 5 }, none_stands, "a Copy is decided over its own ledger"),
            (HoldRuling::NoneStands { ledger: 8, position: 6 }, none_stands, "a Copy is decided at another position of one ledger"),
            (HoldRuling::Released { high: 6, low: 8 }, released, "another release"),
            (HoldRuling::Released { high: 5, low: 9 }, released, "another release"),
            (released, none_stands, "a release and an empty list"), (none_stands, released, "an empty list and a release"),
        ] {
            assert_eq!(later_holds_step(&under(own, original)), LaterHolds::Possible, "{why}");
        }
        for (original, why) in [
            (DroppedOriginal { database: 9, ..dropped }, "the drop of another database"),
            (DroppedOriginal { founder: Some(9), ..dropped }, "a parent that another database founded"),
            (DroppedOriginal { founder: None, ..dropped }, "a parent without a readable birth record"),
            (DroppedOriginal { parent: Some(9), ..dropped }, "a parent that is a branch itself"),
            (DroppedOriginal { writer_epoch: None, ..dropped }, "an order that names no writer"),
            (DroppedOriginal { fence: None, ..dropped }, "a quarantined parent"),
        ] {
            assert_eq!(later_holds_step(&HoldOrigin { original: Some(original), ..branch }), LaterHolds::Possible, "{why}");
        }
        assert_eq!(later_holds_step(&HoldOrigin { original: None, ..branch }), LaterHolds::Possible, "the parent was not dropped");
        assert_eq!(later_holds_step(&HoldOrigin { ruling: None, ..branch }), LaterHolds::Possible, "the branch has no such decision");
        assert_eq!(later_holds_step(&HoldOrigin { founder: Some(9), ..branch }), LaterHolds::Possible, "a branch of another family");
        assert_eq!(later_holds_step(&HoldOrigin { founder: None, ..branch }), LaterHolds::Possible, "no birth record");
        assert_eq!(later_holds_step(&HoldOrigin { writer_epoch: None, ..branch }), LaterHolds::Possible, "its order names no writer");
        let ended = Some(EndedBranch { branch: 3, original: 1 });
        assert_eq!(later_holds_step(&HoldOrigin { ended, ..branch }), LaterHolds::Possible, "an order that names an end is judged as that");
    }

    #[test]
    fn an_uncovered_drop_retires_only_once_every_condition_of_its_exemption_holds() {
        let uncovered = DisposalFacts { coverage_known: false, unread: EXCUSED, ..facts(EndingStep::Dropped) };
        assert!(matches!(disposal_step(uncovered), Disposal::Retire { .. }));
        fn step(unread: UnreadFacts) -> Disposal<i64, u8> {
            disposal_step(DisposalFacts { coverage_known: false, unread, ..facts(EndingStep::Dropped) })
        }
        assert_eq!(step(UnreadFacts { no_hold: false, ..EXCUSED }), Disposal::AwaitCoverage);
        assert_eq!(step(UnreadFacts { hold_current: false, ..EXCUSED }), Disposal::AwaitCoverage, "a hold placed after the order");
        assert_eq!(step(UnreadFacts { recorded: false, ..EXCUSED }), Disposal::RecordUnread);
        assert_eq!(step(UnreadFacts { accounted: false, ..EXCUSED }), Disposal::AwaitCoverage);
        assert_eq!(step(UnreadFacts { readers: FamilyReaders::Unknown, ..EXCUSED }), Disposal::AwaitCoverage);
        let alone = UnreadFacts { readers: FamilyReaders::Nobody, ..EXCUSED };
        assert!(matches!(step(alone), Disposal::Retire { .. }));
        assert_eq!(step(UnreadFacts { accounted: false, ..alone }), Disposal::AwaitCoverage, "its last segment may only be out of reach");
        assert_eq!(step(UnreadFacts { recorded: false, ..alone }), Disposal::RecordUnread);
        assert_eq!(disposal_step(DisposalFacts { has_fork_staging_writers: true, ..uncovered }), Disposal::AwaitCoverage);
        assert_eq!(disposal_step(DisposalFacts { ending: EndingStep::Lost(3), ..uncovered }), Disposal::AwaitCoverage);
    }

    #[test]
    fn a_standing_instance_of_the_ended_issuer_keeps_every_stage_waiting() {
        let covered = DisposalFacts { issued_instance: true, unread: EXCUSED, ..facts(EndingStep::Dropped) };
        assert_eq!(disposal_step(covered), Disposal::AwaitHoldInstance);
        let swept = DisposalFacts {
            tombstone_present: true, has_root_objects: false, has_root_register: false, inventory_empty: true, ..covered
        };
        assert_eq!(disposal_step(swept), Disposal::AwaitHoldInstance);
        assert_eq!(disposal_step(DisposalFacts { issued_instance: false, coverage_known: false, ..swept }), Disposal::Gone);
    }

    #[test]
    fn restore_time_respects_the_committed_lease_and_unpinned_window() {
        assert_eq!(root_restore_time(None, 80, 100, Some(10), 95), i64::MIN);
        assert_eq!(root_restore_time(Some(92), 80, 100, Some(10), 95), 90);
        assert_eq!(root_restore_time(Some(89), 80, 100, Some(10), 95), 89);
        assert_eq!(root_restore_time(Some(92), 80, 100, Some(10), 82), 82);
        assert_eq!(root_restore_time(Some(92), 80, 100, None, 95), 80);
        assert_eq!(root_restore_time(Some(0), -42, i64::MIN, Some(1), 0), -42);
        assert_eq!(root_restore_time(Some(9), -1, i64::MAX, Some(u128::MAX), 10), 0);
    }

    #[test]
    fn a_hold_lapses_only_for_its_tombstone_a_destroy_or_a_witnessed_lower_bound() {
        assert_eq!(retention_hold_step(None, false, false, None), None, "only a drop is held");
        assert_eq!(retention_hold_step(Some(10), false, false, None), Some(10), "no witness keeps it");
        assert_eq!(retention_hold_step(Some(10), false, false, Some(9)), Some(10));
        assert_eq!(retention_hold_step(Some(10), false, false, Some(10)), None);
        assert_eq!(retention_hold_step(Some(10), true, false, Some(0)), None);
        assert_eq!(retention_hold_step(Some(10), false, true, None), None);
    }

    #[test]
    fn a_loss_needs_its_successor() {
        assert_eq!(lost_step::<u8>(None), None);
        assert_eq!(lost_step(Some(4)), Some(4));
    }

    #[test]
    fn claims_release_on_the_end_an_older_epoch_or_a_finished_erase() {
        assert!(claim_collectable_step(true, ClaimStep::Held, 0, false));
        assert!(!claim_collectable_step(false, ClaimStep::Held, 9, true));
        assert!(!claim_collectable_step(false, ClaimStep::WriterEpoch(0), 1, false), "a fork child without its own root");
        assert!(claim_collectable_step(false, ClaimStep::WriterEpoch(0), 1, true));
        assert!(claim_collectable_step(false, ClaimStep::WriterEpoch(2), 3, true));
        assert!(!claim_collectable_step(false, ClaimStep::WriterEpoch(3), 3, true));
        assert!(!claim_collectable_step(false, ClaimStep::EraseJob { active: true }, 3, true));
        assert!(claim_collectable_step(false, ClaimStep::EraseJob { active: false }, 3, true));
    }

    #[test]
    fn an_upload_is_covered_only_by_a_published_root_that_reaches_all_it_can_hold() {
        // An imported database: its versions lie 100 above its positions.
        fn root(at: u64, witnessed: Option<u64>) -> Option<RootReach> { Some(RootReach { at, version: Some(at + 100), witnessed }) }
        fn upload(content: UploadContent) -> UploadStep { UploadStep { epoch: 4, content, expires: 50 } }
        let version = upload(UploadContent::Version(107));
        assert!(!upload_covered_step(version, None, None));
        assert!(!upload_covered_step(version, root(6, Some(90)), None), "a later time says nothing of a named version");
        assert!(upload_covered_step(version, root(7, None), None));
        assert!(!upload_covered_step(version, Some(RootReach { at: 200, version: None, witnessed: None }), None), "a position is no version");
        let unnamed = upload(UploadContent::Version(0));
        assert!(!upload_covered_step(unnamed, root(200, Some(49)), None));
        assert!(upload_covered_step(unnamed, root(200, Some(50)), None));
        assert!(!upload_covered_step(unnamed, root(200, None), Some(TenuresEnded { below: 4, through: 9 })), "its own tenure still writes");
        assert!(!upload_covered_step(unnamed, root(8, None), Some(TenuresEnded { below: 5, through: 9 })), "a root below the end of the tenure");
        assert!(upload_covered_step(unnamed, root(9, None), Some(TenuresEnded { below: 5, through: 9 })));
        assert!(upload_covered_step(upload(UploadContent::Root(7)), root(7, None), None));
        assert!(!upload_covered_step(upload(UploadContent::Root(8)), root(7, None), None));
        assert!(upload_covered_step(UploadStep { expires: 0, ..unnamed }, None, None), "an upload without a lease holds no row");
    }

    #[test]
    fn removal_keeps_in_order_and_deletes_only_with_nothing_holding_the_object() {
        assert_eq!(removal_step(false, false, None::<u8>, false, false), Removal::KeepUnknownCoverage);
        assert_eq!(removal_step(false, true, Some(1_u8), true, true), Removal::KeepUnknownCoverage);
        assert_eq!(removal_step(true, true, Some(1_u8), false, false), Removal::KeepUnsettledRetirement);
        assert_eq!(removal_step(true, false, Some(1_u8), true, true), Removal::KeepReached(1));
        assert_eq!(removal_step(true, false, None::<u8>, true, false), Removal::KeepLiveClaim);
        assert_eq!(removal_step(true, false, None::<u8>, false, true), Removal::KeepLiveClaim);
        assert_eq!(removal_step(true, false, None::<u8>, false, false), Removal::Delete);
    }

    #[test]
    fn the_walk_visits_each_id_once_and_never_pushes_a_visited_one() {
        let (mut frontier, mut visited) = (vec![0], Vec::new());
        assert_eq!(reach_step(&mut frontier, &mut visited, &[]), Some(0));
        assert_eq!(reach_step(&mut frontier, &mut visited, &[1, 2, 0]), Some(2));
        assert_eq!(frontier, vec![1]);
        assert_eq!(reach_step(&mut frontier, &mut visited, &[1, 0, 2]), Some(1), "the duplicate 1 pops once");
        assert_eq!(reach_step(&mut frontier, &mut visited, &[0, 1, 2]), None);
        assert_eq!(visited, vec![0, 2, 1]);
        assert!(is_visited(&visited, 2) && !is_visited(&visited, 3));
    }

    #[test]
    fn a_loss_is_certified_only_through_its_durable_point() {
        assert_eq!(loss_live_through(4, 9), 4);
        assert_eq!(loss_live_through(9, 9), 9);
        assert_eq!(loss_live_through(12, 9), 9, "never past the volatile end");
    }

    #[test]
    fn only_unborn_and_an_unsealed_fork_at_its_inherited_cut_skip_coverage() {
        assert!(skips_coverage_step(&EndingStep::<u8>::Unborn));
        assert!(skips_coverage_step(&EndingStep::<u8>::UnsealedFork { end_position: 4, inherited_cut: 4 }));
        assert!(!skips_coverage_step(&EndingStep::<u8>::UnsealedFork { end_position: 5, inherited_cut: 4 }));
        assert!(!skips_coverage_step(&EndingStep::<u8>::Dropped));
        assert!(!skips_coverage_step(&EndingStep::Lost(1_u8)));
    }

    #[test]
    fn disposal_awaits_holds_successor_and_coverage_before_retiring() {
        assert_eq!(disposal_step(DisposalFacts { held: Some(7), ..facts(EndingStep::Dropped) }), Disposal::AwaitHeld(7));
        assert_eq!(
            disposal_step(DisposalFacts { successor_rooted_or_ended: false, ..facts(EndingStep::Lost(3)) }),
            Disposal::AwaitSuccessor(3),
        );
        assert_eq!(disposal_step(DisposalFacts { coverage_known: false, ..facts(EndingStep::Dropped) }), Disposal::AwaitCoverage);
        assert_eq!(
            disposal_step(DisposalFacts { coverage_known: false, ..facts(EndingStep::Unborn) }),
            Disposal::Retire { include_root_objects: false, tombstone_names_parent: true },
        );
        assert_eq!(
            disposal_step(DisposalFacts { lineage_holds: true, ..facts(EndingStep::Lost(3)) }),
            Disposal::Retire { include_root_objects: true, tombstone_names_parent: false },
        );
    }

    #[test]
    fn disposal_sweeps_until_everything_is_clear_and_only_then_is_gone() {
        let tombstoned = DisposalFacts { tombstone_present: true, has_final_retirement: true, ..facts(EndingStep::Dropped) };
        assert_eq!(disposal_step(tombstoned), Disposal::Sweep);
        let clear = DisposalFacts {
            has_root_objects: false, has_root_register: false, inventory_empty: true, ..tombstoned
        };
        assert_eq!(disposal_step(clear), Disposal::Gone);
        assert_eq!(disposal_step(DisposalFacts { coverage_known: false, ..clear }), Disposal::Sweep);
        assert_eq!(disposal_step(DisposalFacts { has_fork_staging_writers: true, ..clear }), Disposal::AwaitForkStaging);
        assert_eq!(
            disposal_step(DisposalFacts { tombstone_present: false, lineage_holds: true, ..clear }),
            Disposal::AwaitLineage,
        );
        let absent = DisposalFacts {
            has_root_objects: false, has_root_register: false, inventory_empty: true, ..facts(EndingStep::Dropped)
        };
        assert_eq!(
            disposal_step(absent),
            Disposal::Retire { include_root_objects: false, tombstone_names_parent: true },
        );
        let deferred = DisposalFacts {
            ending: EndingStep::Lost(3), has_final_retirement: true, successor_rooted_or_ended: false, ..absent
        };
        assert_eq!(
            disposal_step(deferred),
            Disposal::Retire { include_root_objects: false, tombstone_names_parent: true },
        );
        assert_eq!(disposal_step(DisposalFacts { coverage_known: false, ..deferred }), Disposal::AwaitCoverage);
        assert_eq!(disposal_step(DisposalFacts { tombstone_present: true, ..absent }), Disposal::Gone);
        assert_eq!(disposal_step(DisposalFacts { inventory_empty: false, ..clear }), Disposal::Sweep);
        assert_eq!(disposal_step(DisposalFacts { coverage_known: false, ..absent }), Disposal::AwaitCoverage);
    }
}
