// Pass D kernel step (`rust/crates/reclaim/src/kernel_step.rs`, b3217c23bf): the laws of the task's eight obligations
// over the kernel's pure decisions. The callers bound by `shells/reclaim-kernel-step.json` translate their evidence
// into these steps; `RTDB.Reclaim.Kernel` proves the sequence laws (runs of cert-compactions and of disposer passes).
// Obligation 1's missing-evidence abort is `reach(..)?`'s; its walk is `reach_step`'s, whose laws close the file:
// on a closed graph it terminates after visiting each reachable id once, and `removal_step` deletes only
// when no kept id among them reaches the object (obligations 1 and 7 end to end).
use crate::production::{
    PublishedRoots, Replacement, RootDecision, RootHolds, RootListing, RootPoint, RootRetention, RestoreFloor,
    below_restorable, candidate, covered_by, rank_roots, ranked_prefix, replaced, root_deletion_key, root_may_retire,
    root_restore_time, root_time_permitted, selected_policy,
    ClaimStep, Disposal, DisposalFacts, EndingStep, Removal, claim_collectable_step, compact_through, disposal_step,
    hold_until, witness_passed, is_visited, live_through_of, loss_live_through, lost_step, project_step,
    index_map, published_roots, pushed_ids, queued, reach_step, reach_stepped, removal_step, retention_hold_step, skips_coverage,
    skips_coverage_step, coverage_settled, unread_of, unread_step, FamilyReaders, OwedFacts, OwedStep, owed_step,
    HoldOrigin, HoldRuling, LaterHolds, original_dropped_first_of, drop_fence_step, drop_writer_step, later_holds_step, SuspendWriter, suspend_writer_step,
};
use crate::{coord::DatabaseId, unneeded::Unneeded, ObjectKey, Observed, ReadSince};
use vstd::prelude::*;

verus! {

// Obligation 1: a deletion needs certified coverage, a settled retirement, no reader and no claim.

pub fn a_deletion_is_covered_settled_unreached_and_unclaimed(
    coverage_known: bool, unsettled: bool, reached: Option<u64>, unrooted_tail: bool, live_claim: bool,
) {
    let step = removal_step(coverage_known, unsettled, reached, unrooted_tail, live_claim);
    if matches!(step, Removal::Delete) {
        assert(coverage_known && !unsettled && (reached is None) && !unrooted_tail && !live_claim);
    }
}

pub fn a_reader_keeps_the_object(reader: u64, unrooted_tail: bool, live_claim: bool) {
    let step = removal_step(true, false, Some(reader), unrooted_tail, live_claim);
    assert(step == Removal::KeepReached(reader));
}

/// The evidence of a deletion exists only for an object that nothing holds, and names what was decided. A later reading
/// that began before the probe takes the permission away, and no reading gives it back.
fn a_deletion_rests_on_evidence_about_its_own_object(
    database: DatabaseId, object: ObjectKey, coverage_known: bool, unsettled: bool, reached: Option<u64>,
    unrooted_tail: bool, live_claim: bool, since: ReadSince, other: ReadSince, probe: Observed,
) {
    if let Ok(unneeded) = Unneeded::decide(
        database, object, coverage_known, unsettled, reached, unrooted_tail, live_claim, since,
    ) {
        assert(coverage_known && !unsettled && reached is None && !unrooted_tail && !live_claim);
        assert(unneeded.of_database() == database && unneeded.of_object() == object);
        let before = unneeded.follows(probe);
        let narrowed = unneeded.earliest(other);
        assert(narrowed.of_object() == object);
        let after = narrowed.follows(probe);
        assert(after ==> before && other.place() > probe.place());
    }
}

// Obligation 2: the ranking takes no end-of-life input. Its own-root keep reasons hold for every database, and only
// disposal releases a database's own roots, after its terminal retention hold
// (`restore_selects_the_latest_usable_checkpoint` keeps the newest publication unconditionally).

/// A live point meets the collector's combined floor exactly when its
/// coordinates satisfy the original bounds. Express window age as an
/// unbounded difference, even when the signed subtraction would overflow.
pub(crate) fn root_time_and_history_bounds_are_exact(
    annex: Option<i64>, folded: i64, published: i64, window: Option<u128>, lease: i64,
    point: RootPoint, version: u64, pin: Option<i64>, hold: Option<i64>,
) {
    let time = root_restore_time(annex, folded, published, window, lease);
    assert(time <= lease);
    assert(annex is None ==> time == i64::MIN);
    assert(annex matches Some(t) ==> time <= t);
    let floor = RestoreFloor { version, time: Some(time), pin, hold };
    let covered = below_restorable(point, floor);
    if point.birth_or_empty {
        assert(covered);
    } else if let Some(at) = point.time {
        let ghost age = published as int - at as int;
        let ghost unpinned = at <= folded || (window matches Some(width) && (age >= width || age >= i64::MAX));
        let ghost in_annex = at == i64::MIN || (annex matches Some(t) && at <= t);
        assert(root_time_permitted(annex, folded, published, window, lease, at as int)
            == (in_annex && unpinned && at <= lease));
        assert(covered == (
            (point.version matches Some(v) && v <= version)
            && in_annex && unpinned && at <= lease
            && !(pin matches Some(t) && t < at)
            && !(hold matches Some(t) && t < at)
        ));
    } else {
        assert(!covered);
    }
}

/// The failover window starts at the last publication strictly before
/// the winner. If it has no published predecessor, retain the preceding
/// physical object instead. No earlier publication can lie above that start.
pub fn failover_window_covers_the_latest_predecessor(entries: &[bool], prior: usize) {
    let published = |i: usize| -> (answer: bool)
        requires i < entries@.len(),
        ensures answer == entries@[i as int],
    {
        entries[i]
    };
    assert(index_map(published, entries@));
    let found = published_roots(entries.len(), published, Ghost(entries@));
    if let Some(w) = found {
        assert(entries@[w.newest as int] && entries@[w.oldest as int]);
        if w.oldest == w.newest && w.newest > 0 {
            assert(w.previous matches Some(p) && p + 1 == w.newest);
        }
    }
    if prior < entries.len() && entries[prior] {
        assert(found is Some);
        let w = found.unwrap();
        assert(w.oldest <= prior <= w.newest);
        if prior < w.newest {
            assert(w.previous matches Some(p) && prior <= p < w.newest && entries@[p as int]);
        }
    }
}

/// The collector projects deletion verdicts to a set of keys. Only the
/// permission bit needs to agree at equal keys. Two different hold reasons
/// can safely share a key.
pub(crate) open spec fn agrees_at_key<K>(entries: Seq<(K, RootDecision)>, key: K) -> bool {
    forall|i: int, j: int| 0 <= i < entries.len() && 0 <= j < entries.len()
        && #[trigger] entries[i].0 == key && #[trigger] entries[j].0 == key
        ==> ((entries[i].1 is Delete) == (entries[j].1 is Delete))
}

pub(crate) open spec fn exact_at_key<K>(entries: Seq<(K, RootDecision)>, key: K) -> bool {
    forall|i: int| 0 <= i < entries.len() && #[trigger] entries[i].0 == key
        ==> ((entries[i].1 is Delete) == entries.contains((key, RootDecision::Delete)))
}

pub(crate) proof fn key_projection_exact_iff_agreement<K>(entries: Seq<(K, RootDecision)>, key: K)
    ensures exact_at_key(entries, key) <==> agrees_at_key(entries, key),
{
    if agrees_at_key(entries, key) {
        assert forall|i: int| 0 <= i < entries.len() && #[trigger] entries[i].0 == key
            implies ((entries[i].1 is Delete) == entries.contains((key, RootDecision::Delete))) by {
            if entries.contains((key, RootDecision::Delete)) {
                let j = choose|j: int| 0 <= j < entries.len() && entries[j] == (key, RootDecision::Delete);
                assert(entries[j].0 == key);
            } else if entries[i].1 is Delete {
                assert(entries[i] == (key, RootDecision::Delete));
            }
        }
    }
}

/// A reconciled inventory has one occurrence of each key. Consequently the
/// set of keys passed to revalidation has exactly the permission of that row.
pub(crate) proof fn unique_key_retirement<K>(
    listing: RootListing<K>, policy: RootRetention, entries: Seq<(K, RootDecision)>, target: usize,
)
    requires
        entries.len() == listing.objects.len() == listing.points.len() == listing.holds.len(),
        target < entries.len(),
        ranked_prefix(listing, policy, entries),
        forall|i: int| 0 <= i < entries.len() && #[trigger] listing.objects[i].0 == listing.objects[target as int].0
            ==> i == target,
    ensures ({
        let (key, through, mark) = listing.objects[target as int];
        entries.contains((key, RootDecision::Delete)) == root_may_retire(
            policy, target, listing.points[target as int], through, mark, listing.holds[target as int],
        )
    }),
{
    let key = listing.objects[target as int].0;
    assert forall|i: int| 0 <= i < entries.len() && #[trigger] entries[i].0 == key implies i == target by {
        assert(listing.objects[i].0 == key);
    }
    assert(agrees_at_key(entries, key));
    key_projection_exact_iff_agreement(entries, key);
    assert(entries[target as int].0 == key);
}

/// A replacement supersedes only through the basis the scan selected as
/// newest, and only below that root's own physical position. A basis
/// checked against any other publication releases nothing.
pub(crate) proof fn supersession_needs_the_selected_basis<K>(
    listing: RootListing<K>, floor: RestoreFloor, policy: RootRetention,
)
    requires selected_policy(listing, floor, policy),
    ensures
        policy.superseding matches Some(position) ==> (policy.published matches Some(w)
            && listing.objects[w.newest as int].2.basis && position == listing.objects[w.newest as int].1),
        (policy.published matches Some(w) && !listing.objects[w.newest as int].2.basis) ==> policy.superseding is None,
        forall|point: RootPoint, through: u64, mark: Replacement| #[trigger] replaced(point, through, mark, policy.superseding)
            ==> policy.superseding is Some,
{
}

/// Listing the same unclaimed object twice before a sole publication
/// makes its second occurrence the adjacent fallback. Projecting the first
/// occurrence's deletion by key would erase that fallback as well.
pub(crate) proof fn duplicate_fallback_is_not_exact() {
    let old = RootPoint { birth_or_empty: false, version: Some(1), time: Some(1) };
    let head = RootPoint { birth_or_empty: false, version: Some(2), time: Some(2) };
    let free = RootHolds { registered: false, fork: false, birth: false, claimed: false };
    let unmarked = Replacement { basis: false, materialized_birth: false };
    let listing = RootListing {
        publications: seq![false, false, true],
        points: seq![old, old, head],
        holds: seq![free, free, RootHolds { registered: true, ..free }],
        objects: seq![(7u64, 1u64, unmarked), (7u64, 1u64, unmarked), (8u64, 2u64, unmarked)],
    };
    let floor = RestoreFloor { version: 2, time: None, pin: None, hold: None };
    let roots = PublishedRoots { oldest: 2, newest: 2, previous: Some(1) };
    let policy = RootRetention { published: Some(roots), anchor: Some(2), floor, superseding: None };
    let entries = seq![
        (7u64, RootDecision::Delete),
        (7u64, RootDecision::PreviousRoot),
        (8u64, RootDecision::NewestRoot),
    ];
    assert(selected_policy(listing, floor, policy));
    assert(ranked_prefix(listing, policy, entries));
    assert(entries[0].0 == entries[1].0 && (entries[0].1 is Delete) && !(entries[1].1 is Delete));
    assert(!agrees_at_key(entries, 7u64));
    key_projection_exact_iff_agreement(entries, 7u64);
    assert(!exact_at_key(entries, 7u64));
}

/// A hold that the ranking never saw is served by the anchor. The writer admits it at or above the floor that the ranking
/// used, in version and in time (`rtdb_reclaim::history::hold_admitted`), and the anchor lies at or below that floor.
pub(crate) proof fn the_anchor_serves_a_hold_it_never_saw(point: RootPoint, floor: RestoreFloor, cut: u64, time: i64)
    requires
        covered_by(point, floor),
        floor.version <= cut,
        floor.time matches Some(t) && t <= time,
    ensures
        point.birth_or_empty
            || (point.version matches Some(v) && v <= cut) && (point.time matches Some(at) && at <= time),
{
}

/// Instantiate the complete production pass on arbitrary aligned slices.
/// The ordinal used for the anchor, the decision and the collector key is
/// the same. The key itself need not equal the ordinal or physical position.
pub(crate) fn restore_selects_the_latest_usable_checkpoint(
    points: &[RootPoint], published: &[bool], holds: &[RootHolds], objects: &[(u64, u64, Replacement)],
    floor: RestoreFloor, target: usize,
)
    requires points@.len() == published@.len() == holds@.len() == objects@.len(),
{
    let is_published = |i: usize| -> (answer: bool)
        requires i < published@.len(),
        ensures answer == published@[i as int],
    {
        published[i]
    };
    let inspect = |i: usize| -> (answer: RootHolds)
        requires i < holds@.len(),
        ensures answer == holds@[i as int],
    {
        holds[i]
    };
    let point_at = |i: usize| -> (answer: RootPoint)
        requires i < points@.len(),
        ensures answer == points@[i as int],
    {
        points[i]
    };
    let object_at = |i: usize| -> (answer: (u64, u64, Replacement))
        requires i < objects@.len(),
        ensures answer == objects@[i as int],
    {
        objects[i]
    };
    let ghost listing = RootListing { publications: published@, points: points@, holds: holds@, objects: objects@ };
    let decisions = rank_roots(
        published.len(), floor, is_published, point_at, inspect, object_at,
        Ghost(published@), Ghost(points@), Ghost(holds@), Ghost(objects@),
    );
    let ghost policy = choose|p: RootRetention| #[trigger] selected_policy(listing, floor, p)
        && ranked_prefix(listing, p, decisions@);
    if target < points.len() {
        let (key, through, mark) = objects[target];
        let point = points[target];
        let held = holds[target];
        let (ranked_key, decision) = decisions[target];
        assert(ranked_key == key);
        let selected = root_deletion_key((ranked_key, decision));
        if let Some(selected_key) = selected {
            assert(selected_key == key);
            assert(!held.registered && !held.fork && !held.birth && !held.claimed);
            assert(policy.published matches Some(w) && target < w.newest);
            proof {
                let w = policy.published.unwrap();
                if policy.anchor == Some(target)
                    || (w.previous matches Some(p) && p <= target)
                    || !covered_by(point, floor)
                {
                    assert(replaced(point, through, mark, policy.superseding));
                    assert(policy.superseding == Some(objects@[w.newest as int].1)
                        && objects@[w.newest as int].2.basis);
                }
            }
        }
        proof {
            if forall|i: int| 0 <= i < objects@.len() && #[trigger] objects@[i].0 == key ==> i == target {
                unique_key_retirement(listing, policy, decisions@, target);
                assert((selected is Some) == decisions@.contains((key, RootDecision::Delete)));
            }
            if let Some(roots) = policy.published {
                if let Some(i) = policy.anchor {
                    let basis = points@[i as int];
                    assert(i <= roots.newest);
                    if !basis.birth_or_empty {
                        assert(published@[i as int] || (i < roots.oldest && !holds@[i as int].claimed));
                        assert(basis.version matches Some(v) && v <= floor.version);
                        assert(floor.time matches Some(t) ==> (basis.time matches Some(at) && at <= t));
                        assert(floor.pin matches Some(t) ==> (basis.time matches Some(at) && at <= t));
                        assert(floor.hold matches Some(t) ==> (basis.time matches Some(at) && at <= t));
                    }
                }
                if target <= roots.newest && (published@[target as int] || point.birth_or_empty
                    || (target < roots.oldest && !held.claimed)) && covered_by(point, floor)
                {
                    assert(candidate(points@, published@, holds@, roots, floor, target as int));
                    assert(policy.anchor matches Some(i) && target <= i);
                }
                if roots.newest == target {
                    assert(decision is NewestRoot);
                }
            } else {
                assert(forall|i: int| 0 <= i < published@.len() ==> !#[trigger] published@[i]);
                assert(decision is AboveNewestRoot);
            }
        }
    }
}

// Obligation 3: Gone needs no active hold and complete swept evidence, and a held drop retires only after a keeper
// witness's lower bound reached its deadline.

pub fn gone_only_with_certified_or_excused_evidence(facts: DisposalFacts<i64, u64>) {
    let step = disposal_step(facts);
    if matches!(step, Disposal::Gone) {
        assert((facts.held is None)
            && (facts.coverage_known || skips_coverage(facts.ending) || unread_of(facts) is Excused)
            && !facts.issued_instance && !facts.has_fork_staging_writers
            && !facts.has_root_objects && !facts.has_root_register && facts.tombstone_present
            && !facts.lineage_holds && facts.inventory_empty);
    }
}

pub fn retiring_a_held_drop_needs_a_witnessed_lower_bound_at_its_deadline(
    facts: DisposalFacts<i64, u64>, until: i64, witness_lower: Option<i64>,
)
    requires
        facts.ending is Dropped,
        !facts.has_final_retirement,
        facts.held == hold_until(Some(until), facts.tombstone_present, false, witness_lower),
        !facts.tombstone_present,
{
    let step = disposal_step(facts);
    if matches!(step, Disposal::Retire { .. }) {
        assert(match witness_lower {
            Some(lower) => until <= lower,
            None => false,
        });
    }
}

// Obligation 4: Unknown is Keep. A gap, a range below the certified prefix or a reversed range is Unknown, and
// Unknown keeps the object whatever else the evidence says (the data-deletion defect fixed in 16e14987a5).

pub fn a_gap_projects_unknown(after: u64, through: u64, certified_prefix: u64, covered: u64)
    requires
        after < through,
        covered != through - after,
{
    let known = project_step(after, through, certified_prefix, covered);
    assert(!known);
}

pub fn a_range_below_the_certified_prefix_projects_unknown(after: u64, through: u64, certified_prefix: u64, covered: u64)
    requires
        after < certified_prefix,
{
    let known = project_step(after, through, certified_prefix, covered);
    assert(!known);
}

pub fn a_reversed_range_projects_unknown(after: u64, through: u64, certified_prefix: u64, covered: u64)
    requires
        through < after,
{
    let known = project_step(after, through, certified_prefix, covered);
    assert(!known);
}

pub fn a_known_projection_is_gapless_at_or_above_the_prefix(
    after: u64, through: u64, certified_prefix: u64, covered: u64,
) {
    let known = project_step(after, through, certified_prefix, covered);
    if known {
        assert(certified_prefix <= after && after <= through && (after == through || covered == through - after));
    }
}

pub fn unknown_coverage_is_kept(unsettled: bool, reached: Option<u64>, unrooted_tail: bool, live_claim: bool) {
    let step = removal_step(false, unsettled, reached, unrooted_tail, live_claim);
    assert(step is KeepUnknownCoverage);
}

pub fn a_gapped_range_keeps_its_objects(
    after: u64, through: u64, certified_prefix: u64, covered: u64,
    unsettled: bool, reached: Option<u64>, unrooted_tail: bool, live_claim: bool,
)
    requires
        after < through,
        covered != through - after,
{
    let known = project_step(after, through, certified_prefix, covered);
    let step = removal_step(known, unsettled, reached, unrooted_tail, live_claim);
    assert(step is KeepUnknownCoverage);
}

pub fn unknown_coverage_never_retires_or_goes(facts: DisposalFacts<i64, u64>)
    requires
        !facts.coverage_known,
        !skips_coverage(facts.ending),
        !(unread_of(facts) is Excused),
{
    let step = disposal_step(facts);
    assert(!(step is Gone) && !(step is Retire));
}

// The masking mark of an ended database closes over an erase that its log owes only with the flags stored, and never
// because the publication was refused. `RTDB.Reclaim.UnreadDisposal.Owed` gives the history.

pub fn a_mark_closes_over_an_owed_erase_only_on_record(facts: OwedFacts)
    requires
        facts.readers is Living,
        facts.masked,
        !facts.published,
        !facts.opened_clear,
{
    let step = owed_step(&facts);
    assert(step is Close ==> facts.impossible && facts.recorded);
}

pub fn a_refusal_keeps_the_mark_open(facts: OwedFacts)
    requires
        !(facts.readers is Nobody),
        facts.masked,
        !facts.published,
        !facts.opened_clear,
        !facts.impossible,
{
    let step = owed_step(&facts);
    assert(step is Wait);
}

pub fn an_unknown_family_is_never_taken_as_flagged(facts: OwedFacts)
    requires
        facts.readers is Unknown,
        facts.masked,
        !facts.published,
        !facts.opened_clear,
{
    let step = owed_step(&facts);
    assert(step is Wait);
}

// A range nothing certifies is excused only for a drop, and one missing condition keeps it. `RTDB.Reclaim.UnreadDisposal`
// gives the history that each condition prevents.

pub fn a_possible_legal_hold_keeps_an_unread_range(facts: DisposalFacts<i64, u64>)
    requires
        !facts.unread.no_hold,
{
    let step = unread_step(&facts);
    assert(step is Keep);
}

pub fn a_hold_after_the_order_keeps_an_unread_range(facts: DisposalFacts<i64, u64>)
    requires
        !facts.unread.hold_current,
{
    let step = unread_step(&facts);
    assert(step is Keep);
}

// The decision of an order is final only with RTDB's own record of the database's origin.

pub fn an_order_that_names_no_end_is_final_only_for_a_founder_or_after_the_drop_of_its_original(origin: HoldOrigin)
    requires
        origin.ended is None,
        origin.parent is Some || origin.founder != Some(origin.database),
        origin.parent is None || origin.original is None,
{
    let later = later_holds_step(&origin);
    assert(later is Possible);
}

/// The drop of the original counts only for a direct branch of the founder, over a frozen writer and under one decision.
pub fn the_drop_of_an_original_settles_only_its_own_direct_branch(origin: HoldOrigin) {
    let later = later_holds_step(&origin);
    if matches!(later, LaterHolds::OriginalDroppedFirst) {
        let ghost original = origin.original->Some_0;
        assert(origin.ended is None && origin.writer_epoch is Some);
        assert(origin.original is Some && origin.parent == Some(original.database) && origin.founder == origin.parent);
        assert(original.founder == origin.parent && original.parent is None);
        assert(original.writer_epoch is Some && original.fence is Some);
        assert(origin.ruling == Some(original.ruling));
    }
}

/// A Copy is forked from the original of another installation and takes holds of its own. Its order was decided over another
/// list, or over another read of the same one.
pub fn a_copy_is_not_settled_by_the_drop_of_its_source(origin: HoldOrigin, own: HoldRuling)
    requires
        origin.ended is None,
        origin.parent is Some,
        origin.original is Some,
        origin.ruling == Some(own),
        own != origin.original->Some_0.ruling,
{
    let later = later_holds_step(&origin);
    assert(later is Possible);
}

/// The owner reads that no hold stands, the live writer commits one, and an order that names no writer still arrives.
pub fn an_order_that_names_neither_a_writer_nor_an_end_is_never_final(origin: HoldOrigin)
    requires
        origin.ended is None,
        origin.writer_epoch is None,
{
    let later = later_holds_step(&origin);
    assert(later is Possible);
}

/// A suspension and the erases during it move the epoch of the head, and the frozen writer stays the one an order names. Once
/// that writer was resumed or replaced, the order is refused.
pub fn a_drop_names_the_frozen_writer_until_it_moves(named: u64, current: u64, suspended: Option<u64>) {
    let accepted = drop_writer_step(named, current, suspended, false);
    let frozen = match suspended {
        Some(epoch) => epoch == named,
        None => false,
    };
    if frozen {
        assert(accepted);
    } else {
        assert(!accepted);
    }
}

/// Nothing can suspend a quarantined head or one without room for a park. The order names the epoch of the head then.
pub fn a_drop_of_a_barred_head_names_its_own_epoch(named: u64, current: u64)
    requires
        named != current,
{
    let own = drop_writer_step(current, current, None, true);
    let other = drop_writer_step(named, current, None, true);
    assert(own && !other);
}

/// A decision that was taken over another suspension, or that says nothing about one, never drops a database that can be
/// suspended. One that read the holds in the dropped database itself reaches the fence.
pub fn a_decision_drops_only_under_the_suspension_it_was_taken_over(told: Option<u64>, read: Option<u64>, fence: Option<u64>) {
    let accepted = drop_fence_step(told, read, fence, false);
    if accepted {
        assert(told is Some && told == fence);
        assert(read is Some ==> fence->Some_0 <= read->Some_0);
    }
}

/// A park and a wake move the head's epoch, and a suspension that names the older one still freezes the head. A resume retires
/// every epoch up to the head's, and after it none of them suspends anything.
pub fn a_suspension_names_a_writer_until_a_resume_retires_it(named: u64, current: u64, retired: u64, resumed: u64)
    requires
        retired < named <= current < resumed,
{
    let before = suspend_writer_step(named, current, retired);
    let after = suspend_writer_step(named, resumed, current);
    assert(before is Frozen);
    assert(after is Retired);
}

pub fn an_end_settles_only_the_branch_and_the_parent_it_names(origin: HoldOrigin)
    requires
        origin.ended is Some,
        origin.ended->Some_0.branch != origin.database || origin.parent != Some(origin.ended->Some_0.original),
{
    let later = later_holds_step(&origin);
    assert(later is Possible);
}

pub fn an_unknown_family_or_a_fork_under_way_keeps_an_unread_range(facts: DisposalFacts<i64, u64>)
    requires
        facts.unread.readers is Unknown || facts.has_fork_staging_writers,
{
    let step = unread_step(&facts);
    assert(step is Keep);
}

pub fn an_unaccounted_range_is_kept_with_or_without_a_reader(facts: DisposalFacts<i64, u64>)
    requires
        !facts.unread.accounted,
{
    let step = unread_step(&facts);
    assert(step is Keep);
}

pub fn nothing_unread_is_excused_before_its_incident_is_stored(facts: DisposalFacts<i64, u64>)
    requires
        !facts.unread.recorded,
{
    let step = unread_step(&facts);
    assert(!(step is Excused));
}

pub fn only_a_drop_is_ever_excused(facts: DisposalFacts<i64, u64>)
    requires
        !(facts.ending is Dropped),
{
    let step = unread_step(&facts);
    assert(step is Keep);
}

/// Asking for the record destroys nothing: no retirement, no sweep.
pub fn an_unread_range_is_recorded_before_anything_is_destroyed(facts: DisposalFacts<i64, u64>)
    requires
        !facts.coverage_known,
        !skips_coverage(facts.ending),
        unread_of(facts) is Record,
        !facts.tombstone_present,
{
    let step = disposal_step(facts);
    assert(!(step is Gone) && !(step is Retire) && !(step is Sweep));
}

pub fn an_own_hold_instance_keeps_the_database(facts: DisposalFacts<i64, u64>)
    requires
        facts.issued_instance,
{
    let step = disposal_step(facts);
    assert(step is AwaitHeld || step is AwaitForkStaging || step is AwaitHoldInstance);
}

// Obligation 5: only Unborn and an UnsealedFork ended at its inherited cut skip coverage.

pub fn only_unborn_and_an_unsealed_fork_at_its_cut_skip_coverage(ending: EndingStep<u64>) {
    let skips = skips_coverage_step(&ending);
    assert(skips == match ending {
        EndingStep::Unborn => true,
        EndingStep::UnsealedFork { end_position, inherited_cut } => end_position == inherited_cut,
        _ => false,
    });
}

pub fn a_drop_and_a_loss_never_skip_coverage(successor: u64) {
    let dropped = EndingStep::<u64>::Dropped;
    let lost = EndingStep::Lost(successor);
    let drop_skips = skips_coverage_step(&dropped);
    let loss_skips = skips_coverage_step(&lost);
    assert(!drop_skips && !loss_skips);
}

pub fn an_unsealed_fork_skips_coverage_only_at_its_inherited_cut(end_position: u64, inherited_cut: u64) {
    let fork = EndingStep::<u64>::UnsealedFork { end_position, inherited_cut };
    let skips = skips_coverage_step(&fork);
    assert(skips == (end_position == inherited_cut));
}

pub fn retire_and_gone_cover_every_ending(facts: DisposalFacts<i64, u64>) {
    let step = disposal_step(facts);
    if matches!(step, Disposal::Retire { .. } | Disposal::Gone) {
        assert(coverage_settled(facts));
    }
}

pub fn a_drop_on_uncertified_coverage_awaits_coverage(facts: DisposalFacts<i64, u64>)
    requires
        facts.ending is Dropped,
        facts.held is None,
        !facts.tombstone_present,
        !facts.has_final_retirement,
        !facts.coverage_known,
        !facts.issued_instance,
        unread_of(facts) is Keep,
{
    let step = disposal_step(facts);
    assert(step is AwaitCoverage);
}

// Obligation 6: the RH hold is a drop's only, released by its tombstone or a whole-database destroy, lapses only on a
// keeper-witnessed lower bound, holds the disposal, and pins cert-compact. (It never defers erasure: `due_items`,
// `RTDB.Reclaim.Kernel.the_hold_never_defers_erasure` and `shells/disposal-tombstone.json`.)

pub fn only_a_drop_deadline_holds(tombstone_present: bool, lineage_destroyed: bool, witness_lower: Option<i64>) {
    let held = retention_hold_step(None, tombstone_present, lineage_destroyed, witness_lower);
    assert(held is None);
}

pub fn a_tombstone_or_a_destroyed_lineage_releases_the_hold(
    until: i64, tombstone_present: bool, lineage_destroyed: bool, witness_lower: Option<i64>,
) {
    let by_tombstone = retention_hold_step(Some(until), true, lineage_destroyed, witness_lower);
    let by_destroy = retention_hold_step(Some(until), tombstone_present, true, witness_lower);
    assert((by_tombstone is None) && (by_destroy is None));
}

pub fn a_hold_without_a_keeper_witness_is_kept(until: i64) {
    let held = retention_hold_step(Some(until), false, false, None);
    assert(held == Some(until));
}

pub fn a_witnessed_lower_bound_below_the_deadline_keeps_the_hold(until: i64, lower: i64)
    requires
        lower < until,
{
    let held = retention_hold_step(Some(until), false, false, Some(lower));
    assert(held == Some(until));
}

/// The Link to Logkeeper's witnessed-time rule: with no tombstone and no destroy, a drop's hold lapses exactly when
/// `logkeeper_law::witness_passed(witness_lower, until)` holds, so the hold instantiates the one lapse judgement.
pub fn a_hold_lapses_exactly_when_the_witness_passed_its_deadline(until: i64, witness_lower: Option<i64>) {
    let held = retention_hold_step(Some(until), false, false, witness_lower);
    assert((held is None) <==> witness_passed(witness_lower, until));
    assert((held is Some) ==> held == Some(until));
}

pub fn a_hold_lapses_only_on_a_witnessed_lower_bound_at_its_deadline(until: i64, witness_lower: Option<i64>) {
    let held = retention_hold_step(Some(until), false, false, witness_lower);
    if matches!(held, None) {
        assert(match witness_lower {
            Some(lower) => until <= lower,
            None => false,
        });
    }
}

pub fn a_held_database_awaits_its_deadline(facts: DisposalFacts<i64, u64>)
    requires
        facts.held is Some,
{
    let step = disposal_step(facts);
    assert(match facts.held {
        Some(deadline) => step == Disposal::<i64, u64>::AwaitHeld(deadline),
        None => false,
    });
}

pub fn compaction_stays_below_an_active_pin(
    retained_from: u64, punctured_through: u64, settled_through: u64, pin: u64,
) {
    let through = compact_through(retained_from, punctured_through, settled_through, Some(pin));
    assert(through as int <= if pin == 0 { 0int } else { pin - 1 });
}

// While a hold pins cert-compact at `pin`, the prefix a compaction raises stays at or below `pin`, so the projection of
// `(pin, through]` is unchanged (the frames above `pin` are above the fold, so `covered` is too);
// `RTDB.Reclaim.Kernel.a_held_floor_stays_known_through_every_compaction` runs it over every compaction.
pub fn a_held_floor_keeps_its_projection_through_compaction(
    pin: u64, through: u64, certified_prefix: u64, covered: u64,
    retained_from: u64, punctured_through: u64, settled_through: u64,
)
    requires
        certified_prefix <= pin,
{
    let before = project_step(pin, through, certified_prefix, covered);
    let compacted = compact_through(retained_from, punctured_through, settled_through, Some(pin));
    let raised = if compacted <= certified_prefix { certified_prefix } else { compacted };
    let after = project_step(pin, through, raised, covered);
    assert(after == before);
}

// Obligation 7: forks protect only by reachability. Removal keeps an object only for unknown coverage, an unsettled
// retirement, a reader, an unrooted log tail or a live claim; no other input exists (the shell forbids fork-edge
// inputs). A fork child's birth claim (writer epoch zero) holds only until the child has a live root of its own.

pub fn nothing_but_coverage_retirement_a_reader_or_a_claim_keeps_an_object(
    coverage_known: bool, unsettled: bool, reached: Option<u64>, unrooted_tail: bool, live_claim: bool,
) {
    let step = removal_step(coverage_known, unsettled, reached, unrooted_tail, live_claim);
    assert(!(step is Delete) <==> (!coverage_known || unsettled || (reached is Some) || unrooted_tail || live_claim));
}

pub fn a_fork_birth_claim_holds_until_the_child_has_its_own_root(registered_epoch: u64) {
    let without_root = claim_collectable_step(false, ClaimStep::WriterEpoch(0), registered_epoch, false);
    assert(!without_root);
}

pub fn a_fork_birth_claim_is_released_by_the_child_s_own_root(registered_epoch: u64)
    requires
        0 < registered_epoch,
{
    let with_root = claim_collectable_step(false, ClaimStep::WriterEpoch(0), registered_epoch, true);
    assert(with_root);
}

pub fn the_end_releases_every_claim_and_only_it_releases_a_held_one(
    claimant: ClaimStep, registered_epoch: u64, has_live_roots: bool,
) {
    let at_the_end = claim_collectable_step(true, claimant, registered_epoch, has_live_roots);
    let held = claim_collectable_step(false, ClaimStep::Held, registered_epoch, has_live_roots);
    assert(at_the_end && !held);
}

// Obligation 8: a loss without a successor constructs no ending; a loss retires only after its successor rooted or
// ended, with its root objects, and is Gone only once tombstoned (the loss-path disposal order).

pub fn a_loss_without_a_successor_constructs_no_ending() {
    let ending = lost_step::<u64>(None);
    assert(ending is None);
}

pub fn a_loss_names_its_successor(successor: u64) {
    let ending = lost_step(Some(successor));
    assert(ending == Some(successor));
}

pub fn a_loss_awaits_an_unrooted_successor(facts: DisposalFacts<i64, u64>, successor: u64)
    requires
        facts.ending == EndingStep::Lost(successor),
        facts.held is None,
        !facts.tombstone_present,
        !facts.has_final_retirement,
        !facts.issued_instance,
        !facts.successor_rooted_or_ended,
{
    let step = disposal_step(facts);
    assert(step == Disposal::<i64, u64>::AwaitSuccessor(successor));
}

pub fn loss_retirement_takes_roots_once_and_resumes_only_after_lineage_clears(facts: DisposalFacts<i64, u64>)
    requires
        facts.ending is Lost,
{
    let step = disposal_step(facts);
    if matches!(step, Disposal::Retire { .. }) {
        assert(!facts.tombstone_present);
        if facts.has_final_retirement {
            assert(!facts.has_fork_staging_writers && !facts.lineage_holds && step == Disposal::<i64, u64>::Retire {
                include_root_objects: false,
                tombstone_names_parent: true,
            });
        } else {
            assert(facts.successor_rooted_or_ended && step == Disposal::<i64, u64>::Retire {
                include_root_objects: true,
                tombstone_names_parent: !facts.lineage_holds,
            });
        }
    }
}

// Obligation 8, the loss's coverage (c3278f99d7): a declared loss with checked evidence must be certified only through its
// durable point, never past its volatile end, so (durable, end] is dead by that evidence; a drop or an evidence-less loss
// projects through its end and is Known only when every generation through it is certified.

pub fn a_checked_loss_is_certified_through_its_durable_point_never_past_its_end(durable: u64, end: u64) {
    let live_through = loss_live_through(durable, end);
    assert(live_through <= durable && live_through <= end);
    assert(durable <= end ==> live_through == durable);
    assert(end < durable ==> live_through == end);
}

pub fn a_checked_loss_needs_no_generation_above_its_durable_point(
    durable: u64, end: u64, certified_prefix: u64, covered: u64,
)
    requires
        certified_prefix < durable,
        durable < end,
        covered == durable - certified_prefix,
{
    // `through_loss`: the range ends at the clamped durable point, so the generations of (durable, end] are not asked.
    let live_through = loss_live_through(durable, end);
    let known = project_step(certified_prefix, live_through, certified_prefix, covered);
    assert(live_through == durable);
    assert(known);
}

pub fn an_evidence_less_ending_is_known_only_when_certified_through_its_end(
    end: u64, sealed_through: u64, certified_prefix: u64, covered: u64,
)
    requires
        certified_prefix < end,
{
    // `through_end`: a drop, or a loss without checked evidence, projects through its end (or its sealed packs).
    let through = if end < sealed_through { sealed_through } else { end };
    let known = project_step(certified_prefix, through, certified_prefix, covered);
    if known {
        assert(covered == through - certified_prefix);
        assert(through >= end);
    }
}

// The walk: `reach_step` pushes only unvisited ids, drops no unvisited successor, returns each id at most once and
// only grows the visited set; iterated to an empty frontier it visits exactly the reachable ids.

proof fn lemma_pushed_ids(successors: Seq<u64>, visited: Seq<u64>, upto: int)
    requires
        0 <= upto <= successors.len(),
    ensures
        forall|k: int| 0 <= k < pushed_ids(successors, visited, upto).len()
            ==> successors.contains(#[trigger] pushed_ids(successors, visited, upto)[k])
                && !visited.contains(pushed_ids(successors, visited, upto)[k]),
        forall|i: int| 0 <= i < upto && !visited.contains(#[trigger] successors[i])
            ==> pushed_ids(successors, visited, upto).contains(successors[i]),
    decreases upto,
{
    if upto > 0 {
        lemma_pushed_ids(successors, visited, upto - 1);
        let earlier = pushed_ids(successors, visited, upto - 1);
        let last = successors[upto - 1];
        assert(successors.contains(last));
        if !visited.contains(last) {
            let all = earlier.push(last);
            assert(all == pushed_ids(successors, visited, upto));
            assert forall|k: int| 0 <= k < all.len() implies successors.contains(#[trigger] all[k]) && !visited.contains(all[k]) by {
                if k < earlier.len() {
                    assert(all[k] == earlier[k]);
                } else {
                    assert(all[k] == last);
                }
            }
            assert forall|i: int| 0 <= i < upto && !visited.contains(#[trigger] successors[i]) implies all.contains(successors[i]) by {
                if i < upto - 1 {
                    let j = choose|j: int| 0 <= j < earlier.len() && earlier[j] == successors[i];
                    assert(all[j] == successors[i]);
                } else {
                    assert(all[earlier.len() as int] == last);
                }
            }
        } else {
            assert(earlier == pushed_ids(successors, visited, upto));
        }
    }
}

proof fn lemma_push_keeps(items: Seq<u64>, pushed: u64, kept: u64)
    requires
        items.contains(kept) || kept == pushed,
    ensures
        items.push(pushed).contains(kept),
{
    if items.contains(kept) {
        let i = choose|i: int| 0 <= i < items.len() && items[i] == kept;
        assert(items.push(pushed)[i] == kept);
    } else {
        assert(items.push(pushed)[items.len() as int] == pushed);
    }
}

/// After a step, an unvisited id that was queued is on the new frontier or was returned.
proof fn lemma_queued_survives(
    old_frontier: Seq<u64>, frontier: Seq<u64>, old_visited: Seq<u64>, visited: Seq<u64>, successors: Seq<u64>,
    out: Option<u64>, k: int,
)
    requires
        reach_stepped(old_frontier, frontier, old_visited, visited, successors, out),
        0 <= k < queued(old_frontier, successors, old_visited).len(),
        !old_visited.contains(queued(old_frontier, successors, old_visited)[k]),
    ensures
        frontier.contains(queued(old_frontier, successors, old_visited)[k])
            || out == Some(queued(old_frontier, successors, old_visited)[k]),
{
    if k < frontier.len() {
        assert(frontier[k] == queued(old_frontier, successors, old_visited)[k]);
    }
}

/// The step's facts as membership: what the new frontier holds came from the old frontier or the successors, and no
/// unvisited id of either is lost.
proof fn lemma_step_members(
    old_frontier: Seq<u64>, frontier: Seq<u64>, old_visited: Seq<u64>, visited: Seq<u64>, successors: Seq<u64>,
    out: Option<u64>,
)
    requires
        reach_stepped(old_frontier, frontier, old_visited, visited, successors, out),
    ensures
        forall|x: u64| #[trigger] frontier.contains(x) ==> old_frontier.contains(x) || successors.contains(x),
        forall|x: u64| #[trigger] old_frontier.contains(x) && !old_visited.contains(x)
            ==> frontier.contains(x) || out == Some(x),
        forall|x: u64| #[trigger] successors.contains(x) && !old_visited.contains(x)
            ==> frontier.contains(x) || out == Some(x),
        match out {
            Some(id) => (old_frontier.contains(id) || successors.contains(id)) && !old_visited.contains(id)
                && visited == old_visited.push(id),
            None => frontier.len() == 0 && visited == old_visited,
        },
{
    let all = queued(old_frontier, successors, old_visited);
    let pushed = pushed_ids(successors, old_visited, successors.len() as int);
    lemma_pushed_ids(successors, old_visited, successors.len() as int);
    assert forall|k: int| 0 <= k < all.len() implies old_frontier.contains(#[trigger] all[k]) || successors.contains(all[k]) by {
        if k < old_frontier.len() {
            assert(all[k] == old_frontier[k]);
        } else {
            assert(all[k] == pushed[k - old_frontier.len()]);
        }
    }
    assert forall|x: u64| #[trigger] frontier.contains(x) implies old_frontier.contains(x) || successors.contains(x) by {
        let k = choose|k: int| 0 <= k < frontier.len() && frontier[k] == x;
        assert(frontier[k] == all[k]);
    }
    assert forall|x: u64| #[trigger] old_frontier.contains(x) && !old_visited.contains(x) implies frontier.contains(x) || out == Some(x) by {
        let j = choose|j: int| 0 <= j < old_frontier.len() && old_frontier[j] == x;
        assert(all[j] == x);
        lemma_queued_survives(old_frontier, frontier, old_visited, visited, successors, out, j);
    }
    assert forall|x: u64| #[trigger] successors.contains(x) && !old_visited.contains(x) implies frontier.contains(x) || out == Some(x) by {
        let i = choose|i: int| 0 <= i < successors.len() && successors[i] == x;
        assert(pushed.contains(successors[i]));
        let j = choose|j: int| 0 <= j < pushed.len() && pushed[j] == x;
        assert(all[old_frontier.len() + j] == x);
        lemma_queued_survives(old_frontier, frontier, old_visited, visited, successors, out, old_frontier.len() + j);
    }
    if let Some(id) = out {
        assert(all[frontier.len() as int] == id);
    }
}

pub fn reach_step_pushes_only_unvisited_successors(frontier: &mut Vec<u64>, visited: &mut Vec<u64>, successors: &[u64]) {
    let ghost old_frontier = frontier@;
    let ghost old_visited = visited@;
    let _ = reach_step(frontier, visited, successors);
    proof {
        lemma_pushed_ids(successors@, old_visited, successors@.len() as int);
        let all = queued(old_frontier, successors@, old_visited);
        let pushed = pushed_ids(successors@, old_visited, successors@.len() as int);
        assert forall|k: int| old_frontier.len() <= k < frontier@.len()
            implies !old_visited.contains(#[trigger] frontier@[k]) && successors@.contains(frontier@[k]) by {
            assert(frontier@[k] == all[k]);
            assert(all[k] == pushed[k - old_frontier.len()]);
        }
    }
}

pub fn reach_step_drops_no_unvisited_successor(frontier: &mut Vec<u64>, visited: &mut Vec<u64>, successors: &[u64]) {
    let ghost old_frontier = frontier@;
    let ghost old_visited = visited@;
    let out = reach_step(frontier, visited, successors);
    proof {
        lemma_step_members(old_frontier, frontier@, old_visited, visited@, successors@, out);
    }
    assert(forall|x: u64| #[trigger] successors@.contains(x) && !old_visited.contains(x)
        ==> frontier@.contains(x) || out == Some(x));
}

pub fn reach_step_returns_an_id_at_most_once(
    frontier: &mut Vec<u64>, visited: &mut Vec<u64>, first: &[u64], second: &[u64],
) {
    let a = reach_step(frontier, visited, first);
    let ghost middle = visited@;
    let b = reach_step(frontier, visited, second);
    if let Some(x) = a {
        proof {
            assert(middle[middle.len() - 1] == x);
            assert(middle.contains(x));
        }
        assert(b != Some(x));
    }
}

pub fn reach_step_only_grows_the_visited_set(frontier: &mut Vec<u64>, visited: &mut Vec<u64>, successors: &[u64]) {
    let ghost before = visited@;
    let out = reach_step(frontier, visited, successors);
    proof {
        assert forall|x: u64| #[trigger] before.contains(x) implies visited@.contains(x) by {
            if let Some(id) = out {
                lemma_push_keeps(before, id, x);
            }
        }
    }
}

pub fn is_visited_is_membership(visited: &[u64], id: u64) {
    let found = is_visited(visited, id);
    assert(found == visited@.contains(id));
}

/// An edge of the sharing graph: `to` is one of `from`'s successors.
pub open spec fn edge(graph: Seq<Vec<u64>>, from: u64, to: u64) -> bool {
    (from as int) < graph.len() && graph[from as int]@.contains(to)
}

/// `x` is reached from `start` in at most `steps` edges.
pub open spec fn reaches_within(graph: Seq<Vec<u64>>, start: u64, x: u64, steps: nat) -> bool
    decreases steps,
{
    x == start || (steps > 0 && exists|via: u64|
        reaches_within(graph, start, via, (steps - 1) as nat) && #[trigger] edge(graph, via, x))
}

pub open spec fn reachable(graph: Seq<Vec<u64>>, start: u64, x: u64) -> bool {
    exists|steps: nat| #[trigger] reaches_within(graph, start, x, steps)
}

pub open spec fn closed_graph(graph: Seq<Vec<u64>>) -> bool {
    forall|a: int, k: int| 0 <= a < graph.len() && 0 <= k < graph[a]@.len() ==> (#[trigger] graph[a]@[k] as int) < graph.len()
}

proof fn lemma_start_reachable(graph: Seq<Vec<u64>>, start: u64)
    ensures
        reachable(graph, start, start),
{
    assert(reaches_within(graph, start, start, 0));
}

proof fn lemma_edge_extends(graph: Seq<Vec<u64>>, start: u64, from: u64, to: u64)
    requires
        reachable(graph, start, from),
        edge(graph, from, to),
    ensures
        reachable(graph, start, to),
{
    reveal_with_fuel(reaches_within, 2);
    let steps = choose|steps: nat| #[trigger] reaches_within(graph, start, from, steps);
    let next_steps: nat = (steps + 1) as nat;
    assert((next_steps - 1) as nat == steps);
    assert(reaches_within(graph, start, from, (next_steps - 1) as nat) && edge(graph, from, to));
    assert(reaches_within(graph, start, to, next_steps));
}

proof fn lemma_closed_contains(graph: Seq<Vec<u64>>, start: u64, visited: Seq<u64>, x: u64, steps: nat)
    requires
        visited.contains(start),
        forall|v: u64, s: u64| visited.contains(v) && #[trigger] edge(graph, v, s) ==> visited.contains(s),
        reaches_within(graph, start, x, steps),
    ensures
        visited.contains(x),
    decreases steps,
{
    reveal_with_fuel(reaches_within, 2);
    if x != start {
        assert(steps > 0);
        let via = choose|via: u64| reaches_within(graph, start, via, (steps - 1) as nat) && #[trigger] edge(graph, via, x);
        lemma_closed_contains(graph, start, visited, via, (steps - 1) as nat);
    }
}

/// Count the unvisited member indices.
/// Forks, cycles and duplicate edges can grow the queue as this count falls.
spec fn remaining(size: nat, seen: Seq<u64>) -> nat
    decreases size,
{
    if size == 0 { 0 } else {
        remaining((size - 1) as nat, seen)
            + if seen.contains((size - 1) as u64) { 0nat } else { 1nat }
    }
}

proof fn remaining_empty(size: nat)
    ensures remaining(size, Seq::empty()) == size,
    decreases size,
{
    if size > 0 {
        remaining_empty((size - 1) as nat);
    }
}

proof fn visit_one(size: nat, seen: Seq<u64>, id: u64)
    requires
        size <= u64::MAX as nat,
        !seen.contains(id),
    ensures
        remaining(size, seen.push(id)) + (if id < size { 1nat } else { 0nat }) == remaining(size, seen),
    decreases size,
{
    if size > 0 {
        visit_one((size - 1) as nat, seen, id);
        let last = (size - 1) as u64;
        assert(last as int == size - 1);
        if last == id || seen.contains(last) {
            lemma_push_keeps(seen, id, last);
        } else if seen.push(id).contains(last) {
            let k = choose|k: int| 0 <= k < seen.push(id).len() && seen.push(id)[k] == last;
            assert(k < seen.len());
            assert(seen[k] == last);
            assert(seen.contains(last));
        }
    }
}

/// On a finite closed graph the walk terminates after one successful
/// `reach_step` per reachable member and one final empty result.
pub fn walk_to_an_empty_frontier(graph: &Vec<Vec<u64>>, start: u64) -> (visited: Vec<u64>)
    requires
        (start as int) < graph@.len(),
        closed_graph(graph@),
    ensures
        visited@.len() <= graph@.len(),
        visited@.no_duplicates(),
        forall|x: u64| #[trigger] visited@.contains(x) <==> reachable(graph@, start, x),
        forall|x: u64| #[trigger] visited@.contains(x) ==> (x as int) < graph@.len(),
{
    let mut frontier: Vec<u64> = Vec::new();
    frontier.push(start);
    let mut visited: Vec<u64> = Vec::new();
    let empty: Vec<u64> = Vec::new();
    let mut last: Option<u64> = None;
    proof {
        lemma_start_reachable(graph@, start);
        remaining_empty(graph@.len());
        let size: usize = graph.len();
        assert(size as int <= u64::MAX as int);
        assert(frontier@[0] == start);
    }
    loop
        invariant
            (start as int) < graph@.len(),
            closed_graph(graph@),
            empty@.len() == 0,
            graph@.len() <= u64::MAX as nat,
            remaining(graph@.len(), visited@) + visited@.len() == graph@.len(),
            visited@.no_duplicates(),
            visited@.contains(start) || frontier@.contains(start),
            forall|x: u64| #[trigger] visited@.contains(x) ==> (x as int) < graph@.len() && reachable(graph@, start, x),
            forall|x: u64| #[trigger] frontier@.contains(x) ==> (x as int) < graph@.len() && reachable(graph@, start, x),
            forall|v: u64, s: u64| visited@.contains(v) && last != Some(v) && #[trigger] edge(graph@, v, s)
                ==> visited@.contains(s) || frontier@.contains(s),
            match last {
                Some(l) => visited@.contains(l),
                None => visited@.len() == 0,
            },
        ensures
            frontier@.len() == 0,
            visited@.len() <= graph@.len(),
            visited@.no_duplicates(),
            visited@.contains(start),
            forall|x: u64| #[trigger] visited@.contains(x) ==> (x as int) < graph@.len() && reachable(graph@, start, x),
            forall|v: u64, s: u64| visited@.contains(v) && #[trigger] edge(graph@, v, s) ==> visited@.contains(s),
        decreases graph@.len() - visited@.len(),
    {
        let ghost graph_len: usize = graph.len();
        let successors: &Vec<u64> = match last {
            Some(l) => {
                proof {
                    assert((l as int) < graph_len as int);
                    assert(l as usize as int == l as int);
                }
                &graph[l as usize]
            }
            None => &empty,
        };
        proof {
            match last {
                Some(l) => {
                    assert((l as int) < graph@.len());
                    assert(successors@ == graph@[l as int]@);
                }
                None => {
                    assert(successors@ == empty@);
                }
            }
        }
        let ghost old_frontier = frontier@;
        let ghost old_visited = visited@;
        let ghost old_last = last;
        let step = reach_step(&mut frontier, &mut visited, successors);
        proof {
            lemma_step_members(old_frontier, frontier@, old_visited, visited@, successors@, step);
            // every successor handed to the step is an edge from the last returned id
            assert forall|x: u64| #[trigger] successors@.contains(x) implies
                (x as int) < graph@.len() && reachable(graph@, start, x) && (old_last matches Some(l) && edge(graph@, l, x)) by {
                if let Some(l) = old_last {
                    let k = choose|k: int| 0 <= k < successors@.len() && successors@[k] == x;
                    assert(graph@[l as int]@[k] == x);
                    assert(edge(graph@, l, x));
                    lemma_edge_extends(graph@, start, l, x);
                } else {
                    assert(successors@.len() == 0);
                }
            }
        }
        match step {
            Some(id) => {
                proof {
                    assert forall|x: u64| #[trigger] visited@.contains(x) implies (x as int) < graph@.len() && reachable(graph@, start, x) by {
                        let k = choose|k: int| 0 <= k < visited@.len() && visited@[k] == x;
                        if k < old_visited.len() {
                            assert(old_visited[k] == x);
                            assert(old_visited.contains(x));
                        } else {
                            assert(x == id);
                            assert(old_frontier.contains(id) || successors@.contains(id));
                        }
                    }
                    if !old_visited.contains(start) {
                        if old_frontier.contains(start) && !frontier@.contains(start) {
                            lemma_push_keeps(old_visited, id, start);
                        }
                    } else {
                        lemma_push_keeps(old_visited, id, start);
                    }
                    assert forall|v: u64, s: u64| visited@.contains(v) && Some(id) != Some(v) && #[trigger] edge(graph@, v, s)
                        implies visited@.contains(s) || frontier@.contains(s) by {
                        let k = choose|k: int| 0 <= k < visited@.len() && visited@[k] == v;
                        if k == old_visited.len() {
                            assert(v == id);
                        }
                        assert(old_visited[k] == v);
                        assert(old_visited.contains(v));
                        let in_successors = match old_last { Some(l) => l == v, None => false };
                        if in_successors {
                            let i = choose|i: int| 0 <= i < graph@[v as int]@.len() && graph@[v as int]@[i] == s;
                            assert(successors@[i] == s);
                            assert(successors@.contains(s));
                        }
                        if old_visited.contains(s) {
                            lemma_push_keeps(old_visited, id, s);
                        } else if !frontier@.contains(s) {
                            lemma_push_keeps(old_visited, id, s);
                        }
                    }
                    lemma_push_keeps(old_visited, id, id);
                    visit_one(graph@.len(), old_visited, id);
                    assert(visited@.no_duplicates());
                }
                last = Some(id);
            }
            None => {
                proof {
                    assert forall|v: u64, s: u64| visited@.contains(v) && #[trigger] edge(graph@, v, s) implies visited@.contains(s) by {
                        let in_successors = match old_last { Some(l) => l == v, None => false };
                        if in_successors {
                            let i = choose|i: int| 0 <= i < graph@[v as int]@.len() && graph@[v as int]@[i] == s;
                            assert(successors@[i] == s);
                            assert(successors@.contains(s));
                        }
                    }
                }
                break;
            }
        }
    }
    proof {
        assert forall|x: u64| reachable(graph@, start, x) implies #[trigger] visited@.contains(x) by {
            let steps = choose|steps: nat| #[trigger] reaches_within(graph@, start, x, steps);
            lemma_closed_contains(graph@, start, visited@, x, steps);
        }
    }
    visited
}

/// Obligations 1 and 7 end to end: `reach` answers a kept id among the visited ones, or none; `removal_step` then deletes
/// only when no kept id reachable from the object's start reaches it, and keeps it for a reader only when that reader is
/// reachable and kept. A fork protects an object only this way: by being reachable.
pub fn a_deletion_has_no_kept_reachable_reader(
    graph: &Vec<Vec<u64>>, start: u64, kept: &Vec<bool>, unrooted_tail: bool, live_claim: bool,
)
    requires
        (start as int) < graph@.len(),
        closed_graph(graph@),
        kept@.len() == graph@.len(),
{
    let visited = walk_to_an_empty_frontier(graph, start);
    let mut reached: Option<u64> = None;
    let mut index = 0;
    while index < visited.len()
        invariant
            index <= visited@.len(),
            kept@.len() == graph@.len(),
            forall|x: u64| #[trigger] visited@.contains(x) <==> reachable(graph@, start, x),
            forall|x: u64| #[trigger] visited@.contains(x) ==> (x as int) < graph@.len(),
            match reached {
                Some(reader) => visited@.contains(reader) && kept@[reader as int],
                None => forall|k: int| 0 <= k < index ==> !kept@[#[trigger] visited@[k] as int],
            },
        decreases visited@.len() - index,
    {
        let candidate = visited[index];
        let ghost kept_len: usize = kept.len();
        proof {
            assert(visited@.contains(candidate));
            assert((candidate as int) < kept_len as int);
            assert(candidate as usize as int == candidate as int);
        }
        match reached {
            None => {
                if kept[candidate as usize] {
                    reached = Some(candidate);
                }
            }
            Some(_) => {}
        }
        index += 1;
    }
    let step = removal_step(true, false, reached, unrooted_tail, live_claim);
    if matches!(step, Removal::Delete) {
        assert forall|x: u64| reachable(graph@, start, x) implies !kept@[x as int] by {
            assert(visited@.contains(x));
            let k = choose|k: int| 0 <= k < visited@.len() && visited@[k] == x;
        }
    }
    if let Removal::KeepReached(reader) = step {
        assert(reachable(graph@, start, reader) && kept@[reader as int]);
    }
}

}
