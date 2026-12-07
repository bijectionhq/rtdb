use rtdb_budget::kernel::Edge;
use std::collections::BTreeSet;

use {rtdb_budget::kernel::KeyName, rtdb_value::coord::Version};

use crate::graph::{clip_target, reach, reach_target};
use crate::state::{AllocationRecord, AllocationStatus};
use {
    rtdb_budget::kernel::{Digest, DatabaseId, Name},
    crate::{EdgeSet, Edges, Installed, Owner, Position, Reason, Refusal, Root, RootId, SourcePosition, State, Target},
};

pub fn create(
    state: &State,
    edges: &dyn Edges,
    producer: DatabaseId,
    name: &Name,
    digest: Digest,
    children: &[Edge],
) -> Result<State, Refusal> {
    state.require_active()?;
    if !matches!(name, Name::Obj(object) if object.database_id == producer) {
        return Err(Refusal::WrongProducer(name.clone()));
    }
    let reachable = reach(state, edges);
    for edge in children {
        if matches!(edge.name, Name::Cut(_)) {
            return Err(Refusal::InvalidEdge(edge.name.clone()));
        }
        let existing = state.allocations.get(&edge.name);
        let same_producer = existing.is_some_and(|allocation| {
            allocation.producer == producer && state.is_inflight(allocation)
        });
        if state.is_closed(&edge.name) || (!same_producer && !reachable.contains(&edge.name)) {
            return Err(Refusal::Retired(edge.name.clone()));
        }
        match &edge.name {
            Name::Obj(..) | Name::Key(..) if existing.is_none() => {
                return Err(Refusal::InvalidEdge(edge.name.clone()));
            }
            Name::Version(Version(at)) if *at <= state.floor || state.head < *at => {
                return Err(Refusal::InvalidEdge(edge.name.clone()));
            }
            Name::Src(intake)
                if state
                    .source_trim_floor(&intake.src)
                    .is_some_and(|floor| SourcePosition::from(intake.coord) <= floor) =>
            {
                return Err(Refusal::InvalidEdge(edge.name.clone()));
            }
            _ => {}
        }
        if existing
            .and_then(|allocation| allocation.digest)
            .is_some_and(|digest| digest != edge.digest)
        {
            return Err(Refusal::InvalidEdge(edge.name.clone()));
        }
    }
    allocate(
        state,
        producer,
        name.clone(),
        Some(digest),
        EdgeSet::Known(children.to_vec()),
    )
}

impl State {
    pub fn allocate_key(
        &self,
        installed: Installed<'_>,
        producer: DatabaseId,
        domain: DatabaseId,
        generation: u64,
    ) -> Result<Self, Refusal> {
        if !std::ptr::eq(installed.state, self) {
            return Err(Refusal::NotInstalled {
                current: self.epoch,
            });
        }
        self.require_active()?;
        if self.database != domain {
            return Err(Refusal::WrongKeyDomain);
        }
        allocate(
            self,
            producer,
            Name::Key(KeyName { domain, generation }),
            None,
            EdgeSet::Known(Vec::new()),
        )
    }
}

fn allocate(
    state: &State,
    producer: DatabaseId,
    name: Name,
    digest: Option<Digest>,
    edges: EdgeSet,
) -> Result<State, Refusal> {
    if let Some(&reason) = state.ended.get(&Owner::Session(producer)) {
        return Err(Refusal::Ended(reason));
    }
    if state.allocations.contains_key(&name) {
        return Err(Refusal::Reused(name));
    }
    let mut next = state.clone();
    next.allocations.insert(
        name,
        AllocationRecord {
            producer,
            digest,
            edges,
            status: AllocationStatus::Allocated,
        },
    );
    Ok(next)
}

pub fn retain_session(
    state: &State,
    edges: &dyn Edges,
    session: DatabaseId,
    id: RootId,
    target: Target,
) -> Result<State, Refusal> {
    retain_root(state, edges, Owner::Session(session), id, target)
}

pub fn retain(
    installed: Installed<'_>,
    edges: &dyn Edges,
    owner: Owner,
    id: RootId,
    target: Target,
) -> Result<State, Refusal> {
    if matches!(owner, Owner::Recovery(_)) {
        return Err(Refusal::UnknownRecovery);
    }
    retain_root(installed.state, edges, owner, id, target)
}

pub fn retain_recovery(
    installed: Installed<'_>,
    edges: &dyn Edges,
    checkpoint: u128,
    id: RootId,
    through: Position,
    cover: &dyn crate::RecoveryEdges,
) -> Result<State, Refusal> {
    let state = installed.state;
    state.require_active()?;
    let target = recovery_target(state, through, cover)?;
    retain_root(state, edges, Owner::Recovery(checkpoint), id, target)
}

fn retain_root(
    state: &State,
    edges: &dyn Edges,
    owner: Owner,
    id: RootId,
    target: Target,
) -> Result<State, Refusal> {
    state.require_active()?;
    if let Some(&reason) = state.ended.get(&owner) {
        return Err(Refusal::Ended(reason));
    }
    if state.roots.contains_key(&id) {
        return Err(Refusal::ReusedRoot(id));
    }
    validate_target(state, &target)?;
    let recovery = matches!(owner, Owner::Recovery(_));
    if recovery && !is_recovery_cover(&target) {
        return Err(Refusal::UnknownRecovery);
    }
    let reachable = reach(state, edges);
    if recovery || !reachable.known() || !reachable.contains_target(&target, state.head) {
        let closure = reach_target(state, edges, &target);
        if recovery && !closure.known() {
            return Err(Refusal::UnknownRecovery);
        }
        if let Some(name) = closure.first_trimmed(state).or_else(|| {
            state
                .allocations
                .keys()
                .find(|name| state.is_closed(name) && closure.contains(*name))
                .cloned()
        }) {
            return Err(Refusal::Retired(name));
        }
    }
    let mut next = state.clone();
    next.roots.insert(
        id,
        Root {
            owner,
            target,
            released: None,
        },
    );
    Ok(next)
}

pub(crate) fn is_recovery_cover(target: &Target) -> bool {
    let Some(cut) = target.cuts.filter(|cuts| cuts.last() == Some(cuts.first())) else {
        return false;
    };
    !target.names.is_empty()
        && target
            .names
            .iter()
            .all(|name| matches!(name, Name::Obj(..) | Name::Key(..)))
        && crate::decision::recovery_suffix(cut.first(), target.from)
}

pub(crate) fn validate_target(state: &State, target: &Target) -> Result<(), Refusal> {
    if target.names.is_empty() && target.cuts.is_none() && target.from.is_none() {
        return Err(Refusal::InvalidTarget);
    }
    if let Some(cuts) = target.cuts {
        validate_cut(state, cuts.first())?;
        if let Some(last) = cuts.last() {
            validate_cut(state, last)?;
        }
    }
    if target.from.is_some_and(|first| first <= state.floor) {
        return Err(Refusal::BelowFloor { floor: state.floor });
    }
    for name in &target.names {
        match name {
            Name::Cut(cut) => {
                if cut.database_id != state.database {
                    return Err(Refusal::InvalidTarget);
                }
                validate_cut(state, cut.through.0)?;
            }
            Name::Version(Version(at)) if *at <= state.floor => {
                return Err(Refusal::BelowFloor { floor: state.floor });
            }
            Name::Version(Version(at)) if state.head < *at => {
                return Err(Refusal::BeyondHead { head: state.head });
            }
            Name::Src(intake)
                if state
                    .source_trim_floor(&intake.src)
                    .is_some_and(|floor| SourcePosition::from(intake.coord) <= floor) =>
            {
                return Err(Refusal::Retired(name.clone()));
            }
            Name::Obj(..) | Name::Key(..)
                if !state.allocations.contains_key(name) || state.is_closed(name) =>
            {
                return Err(Refusal::Retired(name.clone()));
            }
            _ => {}
        }
    }
    Ok(())
}

fn validate_cut(state: &State, cut: Position) -> Result<(), Refusal> {
    if cut < state.cut_floor() {
        return Err(Refusal::BelowFloor {
            floor: state.cut_floor(),
        });
    }
    if state.head < cut {
        return Err(Refusal::BeyondHead { head: state.head });
    }
    Ok(())
}

pub fn release(state: &State, id: RootId, reason: Reason) -> Result<State, Refusal> {
    let Some(root) = state.roots.get(&id) else {
        return Ok(state.clone());
    };
    if state.root_ended(root).is_some() {
        return Ok(state.clone());
    }
    let mut next = state.clone();
    let mut ended = root.clone();
    ended.released = Some(reason);
    next.roots.insert(id, ended);
    preserve_recovery(state, next)
}

pub fn release_allocation(
    state: &State,
    producer: DatabaseId,
    name: &Name,
) -> Result<State, Refusal> {
    let Some(allocation) = state.allocations.get(name) else {
        return Ok(state.clone());
    };
    if allocation.producer != producer {
        return Err(Refusal::WrongProducer(name.clone()));
    }
    let mut next = state.clone();
    if allocation.status == AllocationStatus::Allocated {
        let mut released = allocation.clone();
        released.status = AllocationStatus::Released;
        next.allocations.insert(name.clone(), released);
    }
    Ok(next)
}

pub fn end(state: &State, owner: Owner, reason: Reason) -> Result<State, Refusal> {
    let mut next = state.clone();
    next.ended.entry(owner).or_insert(reason);
    preserve_recovery(state, next)
}

pub fn clip(
    installed: Installed<'_>,
    rotation: Position,
    erased: Position,
) -> Result<State, Refusal> {
    let state = installed.state;
    state.require_active()?;
    if rotation < erased {
        return Err(Refusal::InvalidTarget);
    }
    if state.head < rotation {
        return Err(Refusal::BeyondHead { head: state.head });
    }
    if rotation <= state.cut_floor() {
        return Ok(state.clone());
    }
    let reason = Reason::Erased(erased);
    let mut next = state.clone();
    next.clips.insert(rotation, reason);
    for (id, root) in state.roots() {
        if matches!(root.owner, Owner::Fork(_))
            && (root.target.cuts.is_some_and(|cuts| cuts.first() < rotation)
                || root
                    .target
                    .names
                    .iter()
                    .any(|name| matches!(name, Name::Cut(cut) if cut.through.0 < rotation)))
        {
            return Err(Refusal::ForkNeedsRetarget(id));
        }
        let mut clipped = root.clone();
        if !clip_target(&mut clipped.target, rotation, root.owner)
            || (clipped.target.names.is_empty()
                && clipped.target.cuts.is_none()
                && clipped.target.from.is_none())
        {
            clipped.released = Some(reason);
        }
        next.roots.insert(id, clipped);
    }
    preserve_recovery(state, next)
}

fn preserve_recovery(before: &State, after: State) -> Result<State, Refusal> {
    if before.has_recovery() && !after.has_recovery() {
        return Err(Refusal::LastRecoveryRoot);
    }
    Ok(after)
}

pub fn advance_head(
    installed: Installed<'_>,
    edges: &dyn Edges,
    head: Position,
) -> Result<State, Refusal> {
    let state = installed.state;
    state.require_active()?;
    if head < state.head {
        return Err(Refusal::RegressedHead);
    }
    let mut next = state.clone();
    next.head = head;
    let closure = reach(&next, edges);
    if let Some(name) = closure.first_trimmed(state).or_else(|| {
        state
            .allocations
            .keys()
            .find(|name| state.is_closed(name) && closure.contains(*name))
            .cloned()
    }) {
        return Err(Refusal::ClosureConflict(name));
    }
    Ok(next)
}

fn recovery_target(
    state: &State,
    through: Position,
    cover: &dyn crate::RecoveryEdges,
) -> Result<Target, Refusal> {
    let EdgeSet::Known(edges) = cover.cover_edges() else {
        return Err(Refusal::UnknownRecovery);
    };
    let mut names = BTreeSet::new();
    for edge in edges {
        let record = state
            .allocations
            .get(&edge.name)
            .ok_or(Refusal::InvalidEdge(edge.name.clone()))?;
        if record.digest.is_some_and(|digest| digest != edge.digest) {
            return Err(Refusal::InvalidEdge(edge.name.clone()));
        }
        names.insert(edge.name);
    }
    Ok(Target {
        names,
        cuts: Some(crate::Cuts::point(through)),
        from: through.checked_add(1),
    })
}
