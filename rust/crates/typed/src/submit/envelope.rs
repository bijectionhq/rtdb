//! Submission boundaries. The codec supplies the byte charge. Both arms share
//! one guard allowance and one mutation allowance, including a terminal erase.
use std::borrow::Cow;

#[path = "envelope_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod envelope_step;

use envelope_step::{self as step, Admission, GuardCharge, Recipes, Terminal};
use super::order::{self, Lane};
use super::{Condition, Guard, Mutation, SUBMIT_BATCH, SUBMIT_ENVELOPE, SubmissionOrdinals, Submit, SubmitEnvelope, reaction::ReactionMutation};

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

/// One order owns the request compared against the receipt and the inverse
/// map for its response. A retained request bypasses today's size limits.
pub struct PreparedSubmission<'a> {
    request: Cow<'a, Submit>,
    ordinals: SubmissionOrdinals,
    admission: Admission,
}

impl PreparedSubmission<'_> {
    pub fn request(&self) -> &Submit { self.request.as_ref() }
    pub fn ordinals(&self) -> &SubmissionOrdinals { &self.ordinals }
    pub fn staged(&self) -> bool { step::is_staged(self.admission) }

    /// The ordering owner checks this again after routing the actual key.
    /// A replay preparation cannot authorize a different fresh request.
    pub fn admits_fresh(&self, expects_epochs: bool) -> bool { step::admits_fresh(self.admission, expects_epochs) }
}

impl Mutation {
    /// Local orders and hosted terminal retries do not consult table placement.
    pub fn unplaced_lane(&self) -> Lane {
        match self {
            Self::Erase(_) => Lane::Terminal,
            _ => Lane::Home,
        }
    }
}

fn terminal_order(ops: &mut Vec<Mutation>) -> Option<Vec<u32>> {
    let lanes = ops.iter().map(Mutation::unplaced_lane).collect::<Vec<_>>();
    let mut ordinals = order::select(&lanes, Lane::Home);
    ordinals.extend(order::select(&lanes, Lane::Terminal));
    let mut original: Vec<_> = ops.drain(..).map(Some).collect();
    for &slot in &ordinals {
        ops.push(original.get_mut(slot)?.take()?);
    }
    ordinals.into_iter().map(|slot| u32::try_from(slot).ok()).collect()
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

    fn mixed_erase(&self) -> bool {
        // Row deadlines are already ordinary mutations in this representation.
        let erases = self.erases();
        order::mixed_erase(erases, self.alternative.is_some(), !self.guards.is_empty(), false,
            erases && self.ops.iter().any(|op| !matches!(op, Mutation::Erase(_))))
    }

    fn repartitions(&self) -> bool {
        self.all_ops().any(|op| matches!(op, Mutation::Reaction(ReactionMutation::Repartition { .. })))
    }

    /// The edits of both arms. An observation is charged as a guard.
    fn edits(&self) -> impl Iterator<Item = &Mutation> { self.all_ops().filter(|op| op.observation().is_none()) }

    /// The recipes that the guards carry, unless one guard alone is above its allowance.
    fn charged_recipes(&self) -> Option<Recipes> {
        self.all_guards().try_fold(Recipes { bytes: 0, largest: 0 }, |held, guard| {
            step::take_guard(held, guard_charge(guard), OPERATION_BYTES, TOTAL_BYTES)
        })
    }

    /// The erases of both arms, unless one edit alone is above its allowance.
    fn charged_erases(&self) -> Option<Terminal> {
        self.edits().try_fold(Terminal { count: 0, bytes: 0 }, |held, op| {
            step::take_edit(held, matches!(op, Mutation::Erase(_)), size(op), OPERATION_BYTES)
        })
    }

    /// The entries and the bytes of a condition that cannot be partitioned.
    fn whole_condition(&self, records: SubmitRecords) -> Option<(usize, usize)> {
        let arm = self.alternative.as_ref()?;
        if matches!(arm.condition, Condition::Guards(_)) { return None; }
        Some((step::remaining(records.mutations, self.edits().count()), size(&arm.condition)))
    }

    /// The plan that the whole request leaves of `plan`, once each part of it fits.
    fn measured_plan(&self, plan: SubmissionPlan, recipes: Recipes, expects_epochs: bool) -> SubmissionPlan {
        let records = self.records();
        let whole = size(self);
        let within = plan != SubmissionPlan::Inline
            || step::whole_fits(records.within(SUBMIT_ENVELOPE), recipes.bytes, whole, TOTAL_BYTES);
        let plan = step::settled(plan, within, self.erases(), expects_epochs);
        // Every host admits the same batch. The recipes keep the allowance of one read.
        if recipes.bytes > TOTAL_BYTES
            || !step::whole_fits(records.within(SUBMIT_BATCH), recipes.bytes, whole, SUBMIT_BATCH.max_bytes as usize)
        {
            return SubmissionPlan::Exceeded;
        }
        // Staged recipes count against the whole operation. Only guard
        // conditions can be partitioned across publication parts.
        if plan == SubmissionPlan::Staged
            && !step::staged_fits(recipes.largest, self.whole_condition(records), OPERATION_BYTES, SUBMIT_ENVELOPE.max_mutations)
        {
            return SubmissionPlan::Exceeded;
        }
        plan
    }

    /// The local profile measures the typed encoding in memory. It needs no
    /// Arrow IPC stream, transport header or lease padding. A single native
    /// decision can realize a staged plan without a network exchange.
    pub fn local_plan(&self, expects_epochs: bool) -> SubmissionPlan {
        let plan = step::candidate(self.guards.len(), SUBMIT_ENVELOPE.max_guards, self.mixed_erase(), self.repartitions(), expects_epochs);
        if plan == SubmissionPlan::Exceeded { return plan; }
        let Some(recipes) = self.charged_recipes() else { return SubmissionPlan::Exceeded };
        let Some(erases) = self.charged_erases() else { return SubmissionPlan::Exceeded };
        if !step::terminal_fits(erases, SUBMIT_ENVELOPE.max_mutations, TOTAL_BYTES) { return SubmissionPlan::Exceeded; }
        self.measured_plan(plan, recipes, expects_epochs)
    }

    /// The request in the order it is executed in, and the places of its operations before.
    fn ordered(&self) -> Option<(Cow<'_, Submit>, SubmissionOrdinals)> {
        let alternate = self.alternative.as_ref().map_or(0, |arm| arm.on_false.len());
        u32::try_from(self.ops.len()).ok()?;
        u32::try_from(alternate).ok()?;
        if !self.mixed_erase() {
            return Some((Cow::Borrowed(self), SubmissionOrdinals::identity(self.ops.len(), alternate)));
        }
        let mut sorted = self.clone();
        let primary = terminal_order(&mut sorted.ops)?;
        let fallback = match &mut sorted.alternative {
            Some(arm) => terminal_order(&mut arm.on_false)?,
            None => Vec::new(),
        };
        Some((Cow::Owned(sorted), SubmissionOrdinals::permuted(primary, fallback)))
    }

    /// Compare retries over the executed order. Moving an erase past an
    /// ordinary edit preserves identity, changing order inside either group
    /// changes identity. Guard and condition positions are never permuted.
    pub fn prepare_local(&self, expects_epochs: bool, retained: bool) -> Option<PreparedSubmission<'_>> {
        let plan = (!retained).then(|| self.local_plan(expects_epochs));
        let admission = step::admission(plan, expects_epochs)?;
        let (request, ordinals) = self.ordered()?;
        Some(PreparedSubmission { request, ordinals, admission })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::submit::{Alternative, AssertionGroup, EraseUnits, Refusal, SubmitSite};
    use rtdb_value::retry_identity::RetryIdentity;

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
    fn terminal_erases_share_one_mutation_budget_across_arms() {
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
        assert_eq!(request.local_plan(false), SubmissionPlan::Staged);
        assert_eq!(request.local_plan(true), SubmissionPlan::Exceeded);
        let prepared = request.prepare_local(false, false).unwrap();
        let mut cause = Refusal::CounterType { mutation: 0 }.at(SubmitSite::Alternative);
        prepared.ordinals().refusal(&mut cause).unwrap();
        assert_eq!(cause, Refusal::CounterType { mutation: 1 }.at(SubmitSite::Alternative));
    }

    #[test]
    fn replay_uses_execution_order_but_reports_the_callers_slots() {
        let mut request = batch();
        let op = Mutation::Observe(Guard::Witnessed { sealed: vec![7] });
        request.ops = vec![erase(1), op.clone(), erase(2)];
        let fresh = request.prepare_local(false, false).unwrap();
        assert!(fresh.staged() && fresh.admits_fresh(false));
        assert!(!fresh.admits_fresh(true));
        assert!(request.prepare_local(true, false).is_none());
        let mut resent = batch();
        resent.ops = vec![op, erase(1), erase(2)];
        let replay = resent.prepare_local(true, true).unwrap();
        assert!(!replay.admits_fresh(false) && !replay.admits_fresh(true));
        assert_eq!(fresh.request(), replay.request());
        let mut reason = Refusal::Erased { mutation: 0, unit: vec![5] };
        let mut retry_reason = reason.clone();
        fresh.ordinals().refusal(&mut reason).unwrap();
        replay.ordinals().refusal(&mut retry_reason).unwrap();
        assert_eq!(reason, Refusal::Erased { mutation: 1, unit: vec![5] });
        assert_eq!(retry_reason, Refusal::Erased { mutation: 0, unit: vec![5] });
        assert!(fresh.ordinals().refusal(&mut Refusal::CounterType { mutation: 3 }).is_none());
        resent.ops.swap(1, 2);
        assert_ne!(fresh.request(), resent.prepare_local(false, true).unwrap().request());
    }

    #[test]
    fn observations_charge_guards_and_epoch_premises_never_stage() {
        let mut request = batch();
        request.ops = vec![Mutation::Observe(Guard::Witnessed { sealed: vec![3] }); SUBMIT_ENVELOPE.max_guards as usize];
        assert_eq!(request.local_plan(false), SubmissionPlan::Inline);
        request.guards.push(Guard::Witnessed { sealed: vec![4] });
        assert_eq!(request.local_plan(false), SubmissionPlan::Staged);
        assert_eq!(request.local_plan(true), SubmissionPlan::Exceeded);
    }

    #[test]
    fn a_batch_above_one_part_is_admitted_up_to_the_batch_limits() {
        let mut request = batch();
        let guard = Guard::Witnessed { sealed: vec![3] };
        request.guards = vec![guard.clone(); SUBMIT_BATCH.max_guards as usize];
        assert_eq!(request.local_plan(false), SubmissionPlan::Staged);
        request.guards.push(guard);
        assert_eq!(request.local_plan(false), SubmissionPlan::Exceeded);
        let wide = Guard::Witnessed { sealed: vec![3; SUBMIT_BATCH.max_bytes_per_operation as usize - 64] };
        request.guards = vec![wide.clone(); 3];
        assert_eq!(request.local_plan(false), SubmissionPlan::Staged);
        request.guards = vec![wide; 5];
        assert_eq!(request.local_plan(false), SubmissionPlan::Exceeded);
    }
}
