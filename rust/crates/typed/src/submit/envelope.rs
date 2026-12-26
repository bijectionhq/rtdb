//! Submission boundaries. The codec supplies the byte charge. Both arms share
//! one guard allowance and one mutation allowance, including a terminal erase.
use super::{Condition, Guard, Mutation, SUBMIT_ENVELOPE, Submit, reaction::ReactionMutation};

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

/// Mapping from physical publication order back to the submitted arm.
#[derive(Default)]
pub struct SubmissionOrdinals {
    primary: Vec<u32>,
    alternative: Vec<u32>,
}

impl SubmissionOrdinals {
    pub fn original(&self, site: super::SubmitSite, ordinal: u32) -> u32 {
        use super::SubmitSite;
        let arm = match site {
            SubmitSite::Condition => return ordinal,
            SubmitSite::Primary => &self.primary,
            SubmitSite::Alternative => &self.alternative,
        };
        arm.get(ordinal as usize).copied().unwrap_or(ordinal)
    }
}

fn terminal_order(ops: &mut Vec<Mutation>) -> Vec<u32> {
    let (ordinary, erasures): (Vec<_>, Vec<_>) = std::mem::take(ops)
        .into_iter().enumerate().partition(|(_, op)| !matches!(op, Mutation::Erase(_)));
    let mut ordinals = Vec::with_capacity(ordinary.len() + erasures.len());
    for (original, op) in ordinary.into_iter().chain(erasures) {
        ordinals.push(original as u32);
        ops.push(op);
    }
    ordinals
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
        self.erases() && (self.alternative.is_some() || !self.guards.is_empty()
            || !self.ops.iter().all(|op| matches!(op, Mutation::Erase(_))))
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

    /// Prepare a local decision after admission, including retries. The
    /// stable partition preserves the relative order within both parts.
    pub fn order_terminal_erases(&mut self) -> Option<SubmissionOrdinals> {
        if !self.mixed_erase() { return Some(SubmissionOrdinals::default()); }
        if u32::try_from(self.ops.len()).is_err()
            || self.alternative.as_ref().is_some_and(|arm| u32::try_from(arm.on_false.len()).is_err())
        {
            return None;
        }
        Some(SubmissionOrdinals {
            primary: terminal_order(&mut self.ops),
            alternative: self.alternative.as_mut().map_or_else(Vec::new, |arm| terminal_order(&mut arm.on_false)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::submit::{Alternative, AssertionGroup, EraseUnits};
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
        assert_eq!(request.order_terminal_erases().unwrap().alternative, [1, 0]);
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
