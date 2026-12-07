// Pass D kernel step (`rust/crates/reclaim/src/kernel_step.rs`, b3217c23bf): the laws of the task's eight obligations
// over the kernel's pure decisions. The callers bound by `shells/reclaim-kernel-step.json` translate their evidence
// into these steps; `RTDB.Reclaim.Kernel` proves the sequence laws (runs of cert-compactions and of disposer passes).
// Obligation 1's missing-evidence abort and obligation 7's reachability walk are `reach(..)?`'s, before `removal_step`
// is asked; here `reached` is that complete answer.
use crate::production::{
    ClaimStep, Disposal, DisposalFacts, EndingStep, claim_collectable_step, compact_through, disposal_step, hold_until,
    lost_step, own_roots_withheld, project_step, removal_step, retention_hold_step, skips_coverage, skips_coverage_step,
};
use vstd::prelude::*;

verus! {

// Obligation 1: a deletion needs certified coverage, a settled retirement, no reader and no claim.

pub fn a_deletion_is_covered_settled_unreached_and_unclaimed(
    coverage_known: bool, unsettled: bool, reached: Option<u64>, unrooted_tail: bool, live_claim: bool,
) {
    let step = removal_step(coverage_known, unsettled, reached, unrooted_tail, live_claim);
    if step is Delete {
        assert(coverage_known && !unsettled && (reached is None) && !unrooted_tail && !live_claim);
    }
}

pub fn a_reader_keeps_the_object(reader: u64, unrooted_tail: bool, live_claim: bool) {
    let step = removal_step(true, false, Some(reader), unrooted_tail, live_claim);
    assert(step == crate::production::Removal::KeepReached(reader));
}

// Obligation 2: own-root keep reasons are withheld only when the final retirement and the checked ending both hold.

pub fn own_roots_are_withheld_only_with_both_witnesses(has_final_retirement: bool, ending_names_database: bool) {
    let withheld = own_roots_withheld(has_final_retirement, ending_names_database);
    assert(withheld ==> has_final_retirement && ending_names_database);
}

pub fn one_witness_alone_withholds_nothing() {
    let retirement_only = own_roots_withheld(true, false);
    let ending_only = own_roots_withheld(false, true);
    assert(!retirement_only && !ending_only);
}

// Obligation 3: Gone needs no active hold and complete swept evidence, and a held drop is Gone only after a keeper
// witness's lower bound reached its deadline.

pub fn gone_only_with_complete_evidence(facts: DisposalFacts<i64, u64>) {
    let step = disposal_step(facts);
    if step is Gone {
        assert((facts.held is None) && facts.predicates_resolved
            && (facts.coverage_known || skips_coverage(facts.ending)) && !facts.has_fork_staging_writers
            && !facts.has_root_objects && !facts.has_root_register && !facts.remaining_objects
            && !facts.lineage_holds && facts.progress_swept && facts.ledger_swept);
    }
}

pub fn gone_after_a_held_drop_needs_a_witnessed_lower_bound_at_its_deadline(
    facts: DisposalFacts<i64, u64>, until: i64, witness_lower: Option<i64>,
)
    requires
        facts.held == hold_until(Some(until), facts.tombstone_present, false, witness_lower),
        !facts.tombstone_present,
{
    let step = disposal_step(facts);
    if step is Gone {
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
{
    let step = disposal_step(facts);
    assert(!(step is Gone) && !(step is Retire));
}

// Obligation 5: predicates are resolved for every ending, and only Unborn and an UnsealedFork ended at its inherited
// cut skip coverage.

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

pub fn retire_and_gone_resolve_predicates_and_cover_every_ending(facts: DisposalFacts<i64, u64>) {
    let step = disposal_step(facts);
    if (step is Retire) || (step is Gone) {
        assert(facts.predicates_resolved && (facts.coverage_known || skips_coverage(facts.ending)));
    }
}

pub fn a_drop_on_uncertified_coverage_awaits_coverage(facts: DisposalFacts<i64, u64>)
    requires
        facts.ending is Dropped,
        facts.held is None,
        !facts.tombstone_present,
        !facts.has_final_retirement,
        facts.predicates_resolved,
        !facts.coverage_known,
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

pub fn a_hold_lapses_only_on_a_witnessed_lower_bound_at_its_deadline(until: i64, witness_lower: Option<i64>) {
    let held = retention_hold_step(Some(until), false, false, witness_lower);
    if held is None {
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
        !facts.successor_rooted_or_ended,
{
    let step = disposal_step(facts);
    assert(step == Disposal::<i64, u64>::AwaitSuccessor(successor));
}

pub fn a_loss_retires_only_after_its_successor_roots_with_its_root_objects(facts: DisposalFacts<i64, u64>)
    requires
        facts.ending is Lost,
{
    let step = disposal_step(facts);
    if step is Retire {
        assert(facts.successor_rooted_or_ended && step == Disposal::<i64, u64>::Retire {
            include_root_objects: true,
            tombstone_names_parent: !facts.lineage_holds,
        });
    }
}

pub fn a_lost_database_is_gone_only_once_tombstoned(facts: DisposalFacts<i64, u64>)
    requires
        facts.ending is Lost,
{
    let step = disposal_step(facts);
    if step is Gone {
        assert(facts.tombstone_present);
    }
}

}
