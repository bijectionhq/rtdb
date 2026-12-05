use std::collections::{BTreeMap, BTreeSet};

use {crate::{Cuts, Owner, Position, State, Target}, rtdb_budget::kernel::DatabaseId};

pub type Age = u64;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct LocalId {
    database: DatabaseId,
    session: DatabaseId,
    sequence: u64,
}

impl LocalId {
    /// The process session that admitted this slot.
    pub fn session(self) -> DatabaseId {
        self.session
    }

    /// The slot's sequence within the session's root table.
    pub fn sequence(self) -> u64 {
        self.sequence
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootError {
    NeedsExact,
    PendingProposal,
    StaleProposal,
    Unacknowledged,
    Closed,
    Exhausted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Dropped {
    Draining,
    Dropped,
}

#[derive(Debug)]
pub struct IoPermit {
    local: LocalId,
}

impl IoPermit {
    /// The slot whose I/O remains active until this permit is finished.
    pub fn local_id(&self) -> LocalId {
        self.local
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Coverage {
    first: Position,
    exact: BTreeSet<Position>,
}

impl Coverage {
    fn targets(&self) -> impl Iterator<Item = Target> + '_ {
        std::iter::once(Cuts::suffix(self.first))
            .chain(self.exact.iter().copied().map(Cuts::point))
            .map(|cuts| Target {
                cuts: Some(cuts),
                ..Target::default()
            })
    }

    fn acknowledged(&self, session: DatabaseId, committed: &State) -> bool {
        self.targets().all(|target| {
            committed
                .roots()
                .any(|(_, root)| root.owner == Owner::Session(session) && root.target == target)
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Proposal {
    database: DatabaseId,
    session: DatabaseId,
    sequence: u64,
    coverage: Coverage,
}

impl Proposal {
    pub fn first(&self) -> Position {
        self.coverage.first
    }

    pub fn exact(&self) -> &BTreeSet<Position> {
        &self.coverage.exact
    }

    pub fn targets(&self) -> impl Iterator<Item = Target> + '_ {
        self.coverage.targets()
    }
}

#[derive(Debug)]
struct Slot<T> {
    cut: Position,
    admitted_at: Age,
    active_io: usize,
    closing: bool,
    cache: Option<T>,
}

#[derive(Debug)]
pub struct RootTable<T = ()> {
    database: DatabaseId,
    session: DatabaseId,
    next_local: u64,
    next_proposal: u64,
    live: BTreeMap<LocalId, Slot<T>>,
    published: Coverage,
    pending: Option<Proposal>,
}

impl<T> RootTable<T> {
    pub fn new(
        session: DatabaseId,
        first: Position,
        committed: &State,
    ) -> Result<Self, RootError> {
        let published = Coverage {
            first,
            exact: BTreeSet::new(),
        };
        if !published.acknowledged(session, committed) {
            return Err(RootError::Unacknowledged);
        }
        Ok(Self {
            database: committed.database(),
            session,
            next_local: 0,
            next_proposal: 1,
            live: BTreeMap::new(),
            published,
            pending: None,
        })
    }

    pub fn admit(&mut self, cut: Position, at: Age) -> Result<LocalId, RootError> {
        self.insert(cut, at, None)
    }

    pub fn admit_cache(&mut self, cut: Position, at: Age, cache: T) -> Result<LocalId, RootError> {
        self.insert(cut, at, Some(cache))
    }

    fn insert(
        &mut self,
        cut: Position,
        admitted_at: Age,
        cache: Option<T>,
    ) -> Result<LocalId, RootError> {
        if !crate::decision::admit(
            cut,
            self.published.first,
            self.published.exact.contains(&cut),
            self.pending.as_ref().map(Proposal::first),
            self.pending
                .as_ref()
                .is_some_and(|p| p.exact().contains(&cut)),
        ) {
            return Err(RootError::NeedsExact);
        }

        let local = LocalId {
            database: self.database,
            session: self.session,
            sequence: self.next_local,
        };
        self.next_local = self.next_local.checked_add(1).ok_or(RootError::Exhausted)?;
        self.live.insert(
            local,
            Slot {
                cut,
                admitted_at,
                active_io: 0,
                closing: false,
                cache,
            },
        );
        Ok(local)
    }

    pub fn cache(&self, id: LocalId) -> Option<&T> {
        let slot = self.live.get(&id)?;
        if slot.closing {
            return None;
        }
        slot.cache.as_ref()
    }

    pub fn begin_io(&mut self, id: LocalId) -> Result<IoPermit, RootError> {
        let slot = self.live.get_mut(&id).ok_or(RootError::Closed)?;
        if slot.closing {
            return Err(RootError::Closed);
        }
        slot.active_io = slot.active_io.checked_add(1).ok_or(RootError::Exhausted)?;
        Ok(IoPermit { local: id })
    }

    /// Returns the closed root ready for removal when its last I/O permit drains.
    pub fn finish_io(&mut self, permit: IoPermit) -> Result<Option<LocalId>, RootError> {
        let local = permit.local;
        let slot = self.live.get_mut(&local).ok_or(RootError::Closed)?;
        slot.active_io = slot.active_io.checked_sub(1).ok_or(RootError::Closed)?;
        Ok((slot.closing && slot.active_io == 0).then_some(local))
    }

    pub fn drop_local(&mut self, id: LocalId) -> Dropped {
        if let Some(slot) = self.live.get_mut(&id) {
            slot.closing = true;
            if slot.active_io != 0 {
                return Dropped::Draining;
            }
        }
        self.live.remove(&id);
        Dropped::Dropped
    }

    pub fn propose(
        &mut self,
        head: Position,
        now: Age,
        escalation_age: Age,
    ) -> Result<Proposal, RootError> {
        self.propose_with_exact(head, now, escalation_age, None)
    }

    pub fn propose_exact(
        &mut self,
        head: Position,
        now: Age,
        escalation_age: Age,
        cut: Position,
    ) -> Result<Proposal, RootError> {
        self.propose_with_exact(head, now, escalation_age, Some(cut))
    }

    fn propose_with_exact(
        &mut self,
        head: Position,
        now: Age,
        escalation_age: Age,
        extra: Option<Position>,
    ) -> Result<Proposal, RootError> {
        if self.pending.is_some() {
            return Err(RootError::PendingProposal);
        }
        if head < self.published.first
            || extra.is_some_and(|cut| head < cut)
            || self.live.values().any(|slot| head < slot.cut)
        {
            return Err(RootError::StaleProposal);
        }
        let mut first = head;
        for slot in self.live.values() {
            let young = now.saturating_sub(slot.admitted_at) < escalation_age;
            if young && self.published.first <= slot.cut {
                first = first.min(slot.cut);
            }
        }

        let exact: BTreeSet<_> = self
            .live
            .values()
            .map(|slot| slot.cut)
            .chain(extra)
            .filter(|&cut| cut < first)
            .collect();
        let proposal = Proposal {
            database: self.database,
            session: self.session,
            sequence: self.next_proposal,
            coverage: Coverage { first, exact },
        };
        self.next_proposal = self
            .next_proposal
            .checked_add(1)
            .ok_or(RootError::Exhausted)?;
        self.pending = Some(proposal.clone());
        Ok(proposal)
    }

    pub fn adopt(&mut self, proposal: &Proposal, committed: &State) -> Result<(), RootError> {
        self.confirm(proposal, committed, &proposal.coverage)?;
        self.published = proposal.coverage.clone();
        self.pending = None;
        Ok(())
    }

    /// Reopen admission after a fresh ledger read confirms the published cover.
    /// Resolve any uncertain proposal CAS first and serialize the read and discard
    /// with all replacements of the published cover.
    pub fn discard_pending(
        &mut self,
        proposal: &Proposal,
        committed: &State,
    ) -> Result<(), RootError> {
        self.confirm(proposal, committed, &self.published)?;
        self.pending = None;
        Ok(())
    }

    fn confirm(
        &self,
        proposal: &Proposal,
        committed: &State,
        coverage: &Coverage,
    ) -> Result<(), RootError> {
        if self.pending.as_ref() != Some(proposal) {
            return Err(RootError::StaleProposal);
        }
        if self.database != committed.database() || !coverage.acknowledged(self.session, committed)
        {
            return Err(RootError::Unacknowledged);
        }
        Ok(())
    }

    pub fn holds_local(&self) -> bool {
        !self.live.is_empty()
    }
}
