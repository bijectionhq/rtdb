//! Submission boundaries. The codec supplies the byte charge. Both arms share
//! one guard allowance and one mutation allowance, including erases.

#[path = "envelope_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod envelope_step;

use envelope_step::{self as step, Admission, GuardCharge, Recipes, Terminal};
use super::{Guard, Mutation, SUBMIT_ENVELOPE, SubmissionOrdinals, Submit, SubmitEnvelope};

pub use envelope_step::SubmissionPlan;

const OPERATION_BYTES: usize = SUBMIT_ENVELOPE.max_bytes_per_operation as usize;
const TOTAL_BYTES: usize = SUBMIT_ENVELOPE.max_bytes as usize;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SubmitRecords {
    pub guards: usize,
    pub mutations: usize,
}

impl SubmitRecords {
    pub fn within(self, envelope: SubmitEnvelope) -> bool {
        step::records_fit(self.guards, self.mutations, envelope.max_guards, envelope.max_mutations)
    }
}

/// One order owns the request compared against the receipt and the ordinal
/// bounds for its response. A retained request bypasses today's size limits.
pub struct PreparedSubmission<'a> {
    request: &'a Submit,
    ordinals: SubmissionOrdinals,
    admission: Admission,
}

impl PreparedSubmission<'_> {
    pub fn request(&self) -> &Submit { self.request }
    pub fn ordinals(&self) -> &SubmissionOrdinals { &self.ordinals }
    /// The ordering owner checks this again after routing the actual key.
    /// A replay preparation cannot authorize a different fresh request.
    pub fn admits_fresh(&self, expects_versions: bool) -> bool { step::admits_fresh(self.admission, expects_versions) }
}

fn size(item: &impl serde::Serialize) -> usize { step::measured(bincode::serialized_size(item).ok()) }

fn guard_charge(guard: &Guard) -> GuardCharge {
    let bytes = size(guard);
    match guard {
        Guard::Answer { recipe, .. } => GuardCharge::Answer { bytes, recipe: recipe.len() },
        Guard::Unchanged { .. } | Guard::Absent { .. } => GuardCharge::Predicate { bytes },
        Guard::Witnessed { .. } | Guard::Global { .. } => GuardCharge::Record { bytes },
    }
}

impl Submit {
    pub fn records(&self) -> SubmitRecords {
        let guards = self.all_guards().count();
        SubmitRecords { guards, mutations: step::remaining(self.decision_records(), guards) }
    }

    /// The edits of both arms. An observation is charged as a guard.
    fn edits(&self) -> impl Iterator<Item = &Mutation> { self.all_ops().filter(|op| op.observation().is_none()) }

    /// The recipes that the guards carry, unless one guard alone is above its allowance.
    fn charged_recipes(&self) -> Option<Recipes> {
        self.all_guards().try_fold(Recipes { bytes: 0 }, |held, guard| {
            step::take_guard(held, guard_charge(guard), OPERATION_BYTES, TOTAL_BYTES)
        })
    }

    /// The erases of both arms, unless one edit alone is above its allowance.
    fn charged_erases(&self) -> Option<Terminal> {
        self.edits().try_fold(Terminal { count: 0, bytes: 0 }, |held, op| {
            step::take_edit(held, matches!(op, Mutation::Erase(_)), size(op), OPERATION_BYTES)
        })
    }

    /// The local codec charges the typed encoding. Both hosts share the
    /// record limits, epoch profile, recipe allowance and aggregate erase cap.
    pub fn local_plan(&self, expects_versions: bool) -> SubmissionPlan {
        let limits = SubmitEnvelope::limits(expects_versions);
        if !self.records().within(limits) { return SubmissionPlan::Exceeded; }
        let Some(recipes) = self.charged_recipes() else { return SubmissionPlan::Exceeded };
        let Some(erases) = self.charged_erases() else { return SubmissionPlan::Exceeded };
        if !step::terminal_fits(erases, SUBMIT_ENVELOPE.max_mutations, TOTAL_BYTES)
            || recipes.bytes > TOTAL_BYTES
            || !step::whole_fits(true, recipes.bytes, size(self), limits.max_bytes as usize)
        {
            return SubmissionPlan::Exceeded;
        }
        SubmissionPlan::Inline
    }

    /// The exact submitted order determines identity and receipt ordinals,
    /// even when erases and ordinary edits alternate in the same arm.
    pub fn prepare_local(&self, expects_versions: bool, retained: bool) -> Option<PreparedSubmission<'_>> {
        let plan = (!retained).then(|| self.local_plan(expects_versions));
        let admission = step::admission(plan, expects_versions)?;
        let alternate = self.alternative.as_ref().map_or(0, |arm| arm.on_false.len());
        u32::try_from(self.ops.len()).ok()?;
        u32::try_from(alternate).ok()?;
        let ordinals = SubmissionOrdinals::identity(self.ops.len(), alternate);
        Some(PreparedSubmission { request: self, ordinals, admission })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::submit::{Alternative, AssertionGroup, Condition, SUBMIT_BATCH, EraseUnits, Refusal, SubmitSite};
    use rtdb_domain::retry_identity::RetryIdentity;

    fn erase(n: u32) -> Mutation {
        Mutation::Erase(EraseUnits {
            units: [u64::from(n).to_be_bytes().to_vec()].into(), permit: [9; 32], hold: None, requested_at: None,
        })
    }

    fn batch() -> Submit {
        Submit {
            database_id: [4; 32], retry_key: RetryIdentity::perpetual([1; 16]).unwrap(),
            ops: Vec::new(), guards: Vec::new(), alternative: None, within: None,
            blinding: None, fence_lineage: None,
        }
    }

    #[test]
    fn erases_share_one_mutation_budget_across_arms() {
        let mut request = batch();
        request.ops = (0..SUBMIT_ENVELOPE.max_mutations).map(erase).collect();
        assert_eq!(request.local_plan(false), SubmissionPlan::Inline);
        request.ops.push(erase(SUBMIT_ENVELOPE.max_mutations));
        assert_eq!(request.local_plan(false), SubmissionPlan::Exceeded);
        let guard = Guard::Witnessed { sealed: vec![3] };
        request.alternative = Some(Alternative {
            condition: Condition::Guards(AssertionGroup::new(vec![guard.clone()]).unwrap()),
            on_false: vec![request.ops.pop().unwrap(), Mutation::Observe(guard)],
        });
        assert_eq!(request.local_plan(false), SubmissionPlan::Exceeded);
        request.ops.pop();
        assert_eq!(request.records(), SubmitRecords { mutations: SUBMIT_ENVELOPE.max_mutations as usize, guards: 2 });
        assert_eq!(request.local_plan(false), SubmissionPlan::Inline);
        assert_eq!(request.local_plan(true), SubmissionPlan::Inline);
        let prepared = request.prepare_local(false, false).unwrap();
        let mut cause = Refusal::CounterType { mutation: 0 }.at(SubmitSite::Alternative);
        prepared.ordinals().refusal(&mut cause).unwrap();
        assert_eq!(cause, Refusal::CounterType { mutation: 0 }.at(SubmitSite::Alternative));
    }

    #[test]
    fn replay_preserves_both_erase_identity_and_the_callers_slots() {
        let mut request = batch();
        let op = Mutation::Observe(Guard::Witnessed { sealed: vec![7] });
        request.ops = vec![erase(1), op.clone(), erase(2)];
        let fresh = request.prepare_local(false, false).unwrap();
        assert!(fresh.admits_fresh(false));
        assert!(!fresh.admits_fresh(true));
        assert!(request.prepare_local(true, false).unwrap().admits_fresh(true));
        let mut resent = batch();
        resent.ops = vec![op, erase(1), erase(2)];
        let replay = resent.prepare_local(true, true).unwrap();
        assert!(!replay.admits_fresh(false) && !replay.admits_fresh(true));
        assert_ne!(fresh.request(), replay.request());
        assert_eq!(fresh.request(), request.prepare_local(false, true).unwrap().request());
        let mut reason = Refusal::Erased { mutation: 0, unit: vec![5] };
        let mut retry_reason = reason.clone();
        fresh.ordinals().refusal(&mut reason).unwrap();
        replay.ordinals().refusal(&mut retry_reason).unwrap();
        assert_eq!(reason, Refusal::Erased { mutation: 0, unit: vec![5] });
        assert_eq!(retry_reason, Refusal::Erased { mutation: 0, unit: vec![5] });
        assert!(fresh.ordinals().refusal(&mut Refusal::CounterType { mutation: 3 }).is_none());
        resent.ops.swap(1, 2);
        assert_ne!(fresh.request(), resent.prepare_local(false, true).unwrap().request());
    }

    #[test]
    fn observations_charge_guards_and_epoch_premises_keep_the_smaller_cap() {
        let mut request = batch();
        request.ops = vec![Mutation::Observe(Guard::Witnessed { sealed: vec![3] }); SUBMIT_ENVELOPE.max_guards as usize];
        assert_eq!(request.local_plan(false), SubmissionPlan::Inline);
        request.guards.push(Guard::Witnessed { sealed: vec![4] });
        assert_eq!(request.local_plan(false), SubmissionPlan::Inline);
        assert_eq!(request.local_plan(true), SubmissionPlan::Exceeded);
    }

    #[test]
    fn a_batch_above_one_part_is_admitted_up_to_the_batch_limits() {
        let mut request = batch();
        let guard = Guard::Witnessed { sealed: vec![3] };
        request.guards = vec![guard.clone(); SUBMIT_BATCH.max_guards as usize];
        assert_eq!(request.local_plan(false), SubmissionPlan::Inline);
        request.guards.push(guard);
        assert_eq!(request.local_plan(false), SubmissionPlan::Exceeded);
        let wide = Guard::Witnessed { sealed: vec![3; SUBMIT_BATCH.max_bytes_per_operation as usize - 64] };
        request.guards = vec![wide.clone(); 3];
        assert_eq!(request.local_plan(false), SubmissionPlan::Inline);
        request.guards = vec![wide; 5];
        assert_eq!(request.local_plan(false), SubmissionPlan::Exceeded);
    }
}
