//! Submission boundaries. The codec supplies the byte charge. Both arms share
//! one guard allowance and one mutation allowance, including a terminal erase.
use std::borrow::Cow;
use super::order::{self, Lane};
use super::{Condition, Guard, Mutation, SUBMIT_ENVELOPE, SubmissionOrdinals, Submit, reaction::ReactionMutation};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SubmitRecords {
    pub guards: usize,
    pub mutations: usize,
}

impl SubmitRecords {
    pub fn fits(self) -> bool {
        self.guards <= SUBMIT_ENVELOPE.max_guards as usize
            && self.mutations <= SUBMIT_ENVELOPE.max_mutations as usize
    }
}

/// A terminal part is indivisible. A staged decision cannot carry a structural
/// epoch premise. An inline erase that exceeds its allowance cannot be split.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubmissionPlan {
    Inline,
    Staged,
    Exceeded,
}

impl SubmissionPlan {
    /// A cheap routing decision before encoding. An inline candidate must
    /// still pass its codec's exact measurement before the first send.
    pub fn candidate(guards: usize, mixed_erase: bool, repartition: bool, expects_epochs: bool) -> Self {
        if mixed_erase || repartition || guards > SUBMIT_ENVELOPE.max_guards as usize {
            if expects_epochs { Self::Exceeded } else { Self::Staged }
        } else {
            Self::Inline
        }
    }

    pub fn oversized(erases: bool, expects_epochs: bool) -> Self {
        if erases || expects_epochs { Self::Exceeded } else { Self::Staged }
    }
}

/// One order owns the request compared against the receipt and the inverse
/// map for its response. A retained request bypasses today's size limits.
pub struct PreparedSubmission<'a> {
    request: Cow<'a, Submit>,
    ordinals: SubmissionOrdinals,
    admission: Admission,
}

enum Admission {
    Retained,
    Inline { expects_epochs: bool },
    Staged,
}

impl PreparedSubmission<'_> {
    pub fn request(&self) -> &Submit { self.request.as_ref() }
    pub fn ordinals(&self) -> &SubmissionOrdinals { &self.ordinals }
    pub fn staged(&self) -> bool { matches!(self.admission, Admission::Staged) }

    /// The ordering owner checks this again after routing the actual key.
    /// A replay preparation cannot authorize a different fresh request.
    pub fn admits_fresh(&self, expects_epochs: bool) -> bool {
        match self.admission {
            Admission::Retained => false,
            Admission::Inline { expects_epochs: measured } => measured == expects_epochs,
            Admission::Staged => !expects_epochs,
        }
    }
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

fn size(item: &impl serde::Serialize) -> usize {
    bincode::serialized_size(item).ok().and_then(|n| usize::try_from(n).ok()).unwrap_or(usize::MAX)
}

impl Submit {
    pub fn records(&self) -> SubmitRecords {
        let guards = self.all_guards().count();
        SubmitRecords { guards, mutations: self.decision_records().saturating_sub(guards) }
    }

    fn mixed_erase(&self) -> bool {
        // Row deadlines are already ordinary mutations in this representation.
        let erases = self.erases();
        order::mixed_erase(erases, self.alternative.is_some(), !self.guards.is_empty(), false,
            erases && self.ops.iter().any(|op| !matches!(op, Mutation::Erase(_))))
    }

    /// The local profile measures the typed encoding in memory. It needs no
    /// Arrow IPC stream, transport header or lease padding. A single native
    /// decision can realize a staged plan without a network exchange.
    pub fn local_plan(&self, expects_epochs: bool) -> SubmissionPlan {
        let envelope = SUBMIT_ENVELOPE;
        let operation = envelope.max_bytes_per_operation as usize;
        let total = envelope.max_bytes as usize;
        let mixed = self.mixed_erase();
        let repartition = self.all_ops().any(|op| matches!(op, Mutation::Reaction(ReactionMutation::Repartition { .. })));
        let mut plan = SubmissionPlan::candidate(self.guards.len(), mixed, repartition, expects_epochs);
        if plan == SubmissionPlan::Exceeded { return plan; }
        let mut terminal = 0usize;
        let mut terminal_bytes = 0usize;
        let mut recipes = 0usize;
        let mut largest_recipe_guard = 0usize;
        for guard in self.all_guards() {
            match guard {
                Guard::Answer { recipe, .. } => {
                    recipes = recipes.saturating_add(recipe.len());
                    let bytes = size(guard);
                    largest_recipe_guard = largest_recipe_guard.max(bytes);
                    if bytes.saturating_sub(recipe.len()) > operation { return SubmissionPlan::Exceeded; }
                }
                Guard::Unchanged { .. } | Guard::Absent { .. } => {
                    if size(guard) > total { return SubmissionPlan::Exceeded; }
                }
                Guard::Witnessed { .. } | Guard::Global { .. } => {
                    if size(guard) > operation { return SubmissionPlan::Exceeded; }
                }
            }
        }
        for op in self.all_ops().filter(|op| op.observation().is_none()) {
            let bytes = size(op);
            if bytes > operation { return SubmissionPlan::Exceeded; }
            if matches!(op, Mutation::Erase(_)) {
                terminal = terminal.saturating_add(1);
                terminal_bytes = terminal_bytes.saturating_add(bytes);
            }
        }
        if terminal > envelope.max_mutations as usize || terminal_bytes > total {
            return SubmissionPlan::Exceeded;
        }
        let records = self.records();
        if plan == SubmissionPlan::Inline && (!records.fits() || recipes > total || size(self).saturating_sub(recipes) > total) {
            plan = SubmissionPlan::oversized(self.erases(), expects_epochs);
        }
        if plan == SubmissionPlan::Staged {
            // Staged recipes count against the whole operation. Only guard
            // conditions can be partitioned across publication parts.
            if largest_recipe_guard > operation { return SubmissionPlan::Exceeded; }
            if let Some(arm) = &self.alternative
                && !matches!(&arm.condition, Condition::Guards(_))
            {
                let entries = records.mutations.saturating_sub(self.all_ops().filter(|op| op.observation().is_none()).count());
                if entries > envelope.max_mutations as usize || size(&arm.condition) > operation {
                    return SubmissionPlan::Exceeded;
                }
            }
        }
        plan
    }

    /// Compare retries over the executed order. Moving an erase past an
    /// ordinary edit preserves identity, changing order inside either group
    /// changes identity. Guard and condition positions are never permuted.
    pub fn prepare_local(&self, expects_epochs: bool, retained: bool) -> Option<PreparedSubmission<'_>> {
        let admission = if retained { Admission::Retained } else {
            match self.local_plan(expects_epochs) {
                SubmissionPlan::Exceeded => return None,
                SubmissionPlan::Staged => Admission::Staged,
                SubmissionPlan::Inline => Admission::Inline { expects_epochs },
            }
        };
        let alternate = self.alternative.as_ref().map_or(0, |arm| arm.on_false.len());
        u32::try_from(self.ops.len()).ok()?;
        u32::try_from(alternate).ok()?;
        let mut request = Cow::Borrowed(self);
        let ordinals = if self.mixed_erase() {
            let sorted = request.to_mut();
            let primary = terminal_order(&mut sorted.ops)?;
            let fallback = match &mut sorted.alternative {
                Some(arm) => terminal_order(&mut arm.on_false)?,
                None => Vec::new(),
            };
            SubmissionOrdinals::permuted(primary, fallback)
        } else {
            SubmissionOrdinals::identity(self.ops.len(), alternate)
        };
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
}
