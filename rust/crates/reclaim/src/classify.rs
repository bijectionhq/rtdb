use std::ops::Bound;

use {rtdb_budget::kernel::DatabaseId, crate::{Owner, Position, Reason, Root, RootId, State}};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadOutcome {
    Fault,
    Refusal(Reason),
}

pub fn classify(state: &State, id: RootId, cut: Position) -> ReadOutcome {
    if state.disposal().is_some()
        && state
            .roots
            .get(&id)
            .is_none_or(|root| !matches!(root.owner, Owner::Fork(_)))
    {
        return ReadOutcome::Refusal(Reason::Disposed);
    }
    if let Some(reason) = clip_reason(state, cut) {
        return ReadOutcome::Refusal(reason);
    }
    let Some(root) = state.roots.get(&id) else {
        return ReadOutcome::Refusal(Reason::Released);
    };
    if let Some(reason) = state.root_ended(root) {
        return ReadOutcome::Refusal(reason);
    }
    classify_live(covers(state, root, cut))
}

/// Classify a provider miss on an object reached through an admitted local slot's cut.
/// Pass the slot's session and cut and a fresh committed snapshot of its database.
/// A local read can keep its cut while the session replaces the durable root that covers it.
pub fn classify_session(state: &State, session: DatabaseId, cut: Position) -> ReadOutcome {
    if state.disposal().is_some() {
        return ReadOutcome::Refusal(Reason::Disposed);
    }
    if let Some(reason) = clip_reason(state, cut) {
        return ReadOutcome::Refusal(reason);
    }
    let owner = Owner::Session(session);
    if let Some(&reason) = state.ended.get(&owner) {
        return ReadOutcome::Refusal(reason);
    }
    let mut roots = state
        .roots()
        .filter(|(_, root)| root.owner == owner)
        .peekable();
    if roots.peek().is_none() {
        return ReadOutcome::Refusal(Reason::Released);
    }
    classify_live(roots.any(|(_, root)| covers(state, root, cut)))
}

fn clip_reason(state: &State, cut: Position) -> Option<Reason> {
    state
        .clips
        .range((Bound::Excluded(cut), Bound::Unbounded))
        .next()
        .map(|(_, &reason)| reason)
}

fn covers(state: &State, root: &Root, cut: Position) -> bool {
    state.head >= cut
        && (root.target.cuts.is_some_and(|cuts| cuts.covers(cut))
            || root.target.names.contains(&state.cut_name(cut)))
}

fn classify_live(covered: bool) -> ReadOutcome {
    if crate::decision::classify_fault(true, covered) {
        ReadOutcome::Fault
    } else {
        ReadOutcome::Refusal(Reason::Floor)
    }
}
