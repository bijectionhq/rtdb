use std::{borrow::Borrow, collections::BTreeSet};

use rtdb_types::kernel::{Intake, Pos};

use crate::graph::{Reach, reach};
use crate::state::AllocationStatus;
use crate::{
    Digest, Edges, Incarnation, Installed, Name, Position, Refusal, SourcePosition, Src, State,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Grant {
    database: Incarnation,
    name: Name,
    digest: Option<Digest>,
}

impl Grant {
    pub fn database(&self) -> Incarnation {
        self.database
    }

    pub fn name(&self) -> &Name {
        &self.name
    }

    pub fn digest(&self) -> Option<Digest> {
        self.digest
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Settled {
    Deleted,
    ConclusivelyAbsent,
}

pub fn plan(state: &State, edges: &dyn Edges, candidates: &[Name]) -> Vec<Name> {
    let reachable = reach(state, edges);
    candidates
        .iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|name| grantable(state, &reachable, name))
        .cloned()
        .collect()
}

fn grantable(state: &State, reachable: &Reach, name: &Name) -> bool {
    crate::decision::grantable(
        state.allocations.contains_key(name),
        reachable.contains(name),
        state.is_closed(name),
    )
}

pub fn grant(
    installed: Installed<'_>,
    edges: &dyn Edges,
    candidates: &[Name],
) -> (State, Vec<Grant>) {
    let state = installed.state;
    let names = plan(state, edges, candidates);
    let mut next = state.clone();
    let mut grants = Vec::with_capacity(names.len());
    for name in names {
        if let Some(allocation) = next.allocations.get_mut(&name) {
            allocation.status = AllocationStatus::Granted;
            grants.push(Grant {
                database: state.database,
                name,
                digest: allocation.digest,
            });
        }
    }
    (next, grants)
}

impl State {
    pub fn pending_grants(&self) -> impl Iterator<Item = Grant> + '_ {
        self.allocations
            .iter()
            .filter(|(_, allocation)| allocation.status == AllocationStatus::Granted)
            .map(|(name, allocation)| Grant {
                database: self.database,
                name: name.clone(),
                digest: allocation.digest,
            })
    }

    /// Reissue a durable grant when a listing detects a late put of a settled name.
    pub fn retry_grant(&self, name: impl Borrow<Name>) -> Option<Grant> {
        let name = name.borrow();
        let record = self.allocations.get(name)?;
        self.is_closed(name).then(|| Grant {
            database: self.database,
            name: name.clone(),
            digest: record.digest,
        })
    }
}

pub fn settle(state: &State, grant: &Grant, _outcome: Settled) -> Result<State, Refusal> {
    if grant.database != state.database {
        return Err(Refusal::InvalidGrant);
    }
    let Some(allocation) = state.allocations.get(&grant.name) else {
        return Err(Refusal::InvalidGrant);
    };
    if !state.is_closed(&grant.name) || allocation.digest != grant.digest {
        return Err(Refusal::InvalidGrant);
    }
    let mut next = state.clone();
    let mut settled = allocation.clone();
    settled.status = AllocationStatus::Settled;
    next.allocations.insert(grant.name.clone(), settled);
    Ok(next)
}

pub fn trim_bound(state: &State, edges: &dyn Edges) -> Position {
    reach(state, edges)
        .replica_from()
        .map_or(state.head, |first| first - 1)
}

pub fn trim_bound_src(state: &State, edges: &dyn Edges, source: &Src) -> Option<SourcePosition> {
    state.require_active().ok()?;
    let through = edges.intake_at(source, state.floor)?;
    let first = reach(state, edges).first_source(source).map(|pos| pos.0);
    crate::decision::source_trim_bound(through.0, first).map(SourcePosition)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TrimGrant {
    database: Incarnation,
    through: Position,
}

impl TrimGrant {
    pub fn database(self) -> Incarnation {
        self.database
    }

    pub fn through(self) -> Position {
        self.through
    }
}

pub fn grant_trim(
    installed: Installed<'_>,
    edges: &dyn Edges,
    through: Position,
) -> Result<(State, TrimGrant), Refusal> {
    let state = installed.state;
    if !state.has_recovery() {
        return Err(Refusal::LastRecoveryRoot);
    }
    let bound = trim_bound(state, edges);
    if through > state.floor && through > bound {
        return Err(Refusal::Retired(Name::Pos(Pos(through))));
    }
    let mut next = state.clone();
    next.floor = state.floor.max(through);
    let grant = TrimGrant {
        database: state.database,
        through: next.floor,
    };
    Ok((next, grant))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceTrimGrant {
    database: Incarnation,
    source: Src,
    through: SourcePosition,
}

impl SourceTrimGrant {
    pub fn database(&self) -> Incarnation {
        self.database
    }

    pub fn source(&self) -> &Src {
        &self.source
    }

    pub fn through(&self) -> SourcePosition {
        self.through
    }
}

pub fn grant_trim_src(
    installed: Installed<'_>,
    edges: &dyn Edges,
    source: Src,
    through: SourcePosition,
) -> Result<(State, SourceTrimGrant), Refusal> {
    let state = installed.state;
    state.require_active()?;
    let current = state.source_trim_floor(&source);
    if current.is_none_or(|floor| through > floor)
        && trim_bound_src(state, edges, &source).is_none_or(|bound| through > bound)
    {
        return Err(Refusal::Retired(Name::Src(Intake {
            src: source,
            coord: through.into(),
        })));
    }
    let mut next = state.clone();
    let through = current.map_or(through, |floor| floor.max(through));
    next.source_floors.insert(source.clone(), through);
    Ok((
        next,
        SourceTrimGrant {
            database: state.database,
            source,
            through,
        },
    ))
}
