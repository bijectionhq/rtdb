use std::ops::Bound;

use crate::{Name, Position, Reason, RootId, State};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadOutcome {
    Fault,
    Refusal(Reason),
}

pub fn classify(state: &State, id: RootId, cut: Position) -> ReadOutcome {
    if let Some((_, &reason)) = state
        .clips
        .range((Bound::Excluded(cut), Bound::Unbounded))
        .next()
    {
        return ReadOutcome::Refusal(reason);
    }
    let Some(root) = state.roots.get(&id) else {
        return ReadOutcome::Refusal(Reason::Released);
    };
    if let Some(reason) = state.root_ended(root) {
        return ReadOutcome::Refusal(reason);
    }
    let covered = state.head >= cut
        && (root.target.cuts.is_some_and(|cuts| cuts.covers(cut))
            || root.target.names.contains(&Name::Cut(cut)));
    if crate::decision::classify_fault(state.root_ended(root).is_none(), covered) {
        ReadOutcome::Fault
    } else {
        ReadOutcome::Refusal(Reason::Floor)
    }
}
