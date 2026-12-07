use std::collections::BTreeMap;

use {rtdb_budget::kernel::Cut, rtdb_value::coord::Version};

use {rtdb_budget::kernel::{Digest, DatabaseId, Name, Src}, crate::{DisposalImage, EdgeSet, Epoch, Owner, Position, Reason, Refusal, RootId, SourcePosition, Target}};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AllocationStatus {
    Allocated,
    Released,
    Granted,
    Settled,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AllocationRecord {
    pub producer: DatabaseId,
    pub digest: Option<Digest>,
    pub edges: EdgeSet,
    pub status: AllocationStatus,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Root {
    pub owner: Owner,
    pub target: Target,
    pub released: Option<Reason>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct State {
    pub(crate) database: DatabaseId,
    pub(crate) epoch: Option<Epoch>,
    pub(crate) head: Position,
    pub(crate) disposal: Option<DisposalImage>,
    pub(crate) floor: Position,
    pub(crate) source_floors: BTreeMap<Src, SourcePosition>,
    pub(crate) allocations: BTreeMap<Name, AllocationRecord>,
    pub(crate) roots: BTreeMap<RootId, Root>,
    pub(crate) ended: BTreeMap<Owner, Reason>,
    pub(crate) clips: BTreeMap<Position, Reason>,
}

impl State {
    pub fn new(database: DatabaseId) -> Self {
        Self {
            database,
            epoch: None,
            head: 0,
            disposal: None,
            floor: 0,
            source_floors: BTreeMap::new(),
            allocations: BTreeMap::new(),
            roots: BTreeMap::new(),
            ended: BTreeMap::new(),
            clips: BTreeMap::new(),
        }
    }

    pub fn database(&self) -> DatabaseId {
        self.database
    }

    pub fn cut_name(&self, cut: Position) -> Name {
        Name::Cut(Cut {
            database_id: self.database,
            through: Version(cut),
        })
    }

    pub fn epoch(&self) -> Option<Epoch> {
        self.epoch
    }

    pub fn head(&self) -> Position {
        self.head
    }

    pub(crate) fn disposal(&self) -> Option<DisposalImage> {
        self.disposal
    }

    pub(crate) fn require_active(&self) -> Result<(), Refusal> {
        if self.disposal.is_some() {
            return Err(Refusal::Ended(Reason::Disposed));
        }
        Ok(())
    }

    pub fn trim_floor(&self) -> Position {
        self.floor
    }

    pub fn source_trim_floor(&self, source: &Src) -> Option<SourcePosition> {
        self.source_floors.get(source).copied()
    }

    pub fn cut_floor(&self) -> Position {
        self.clips.last_key_value().map_or(0, |(&floor, _)| floor)
    }

    /// Every allocation, including granted and settled names that cannot be reused.
    pub fn allocations(&self) -> impl Iterator<Item = (&Name, &AllocationRecord)> {
        self.allocations.iter()
    }

    pub fn roots(&self) -> impl Iterator<Item = (RootId, &Root)> {
        self.roots
            .iter()
            .filter(|(_, root)| self.root_ended(root).is_none())
            .map(|(&id, root)| (id, root))
    }

    pub fn is_settled(&self, name: impl std::borrow::Borrow<Name>) -> bool {
        self.allocations
            .get(name.borrow())
            .is_some_and(|allocation| allocation.status == AllocationStatus::Settled)
    }

    pub fn require_installed(&self, epoch: Epoch) -> Result<Installed<'_>, Refusal> {
        if crate::decision::installed(self.epoch, epoch) {
            Ok(Installed { state: self })
        } else {
            Err(Refusal::NotInstalled {
                current: self.epoch,
            })
        }
    }

    pub(crate) fn root_ended(&self, root: &Root) -> Option<Reason> {
        root.released
            .or_else(|| self.ended.get(&root.owner).copied())
    }

    pub(crate) fn has_recovery(&self) -> bool {
        self.roots()
            .any(|(_, root)| matches!(root.owner, Owner::Recovery(_)))
    }

    pub(crate) fn is_inflight(&self, allocation: &AllocationRecord) -> bool {
        self.disposal.is_none()
            && allocation.status == AllocationStatus::Allocated
            && !self
                .ended
                .contains_key(&Owner::Session(allocation.producer))
    }

    pub(crate) fn is_closed(&self, name: &Name) -> bool {
        self.allocations.get(name).is_some_and(|allocation| {
            matches!(
                allocation.status,
                AllocationStatus::Granted | AllocationStatus::Settled
            )
        })
    }
}

/// The writer epoch of a snapshot. The ledger adapter reads this from a committed CAS value.
#[derive(Clone, Copy, Debug)]
pub struct Installed<'s> {
    pub(crate) state: &'s State,
}

pub fn install(state: &State, epoch: Epoch) -> Result<State, Refusal> {
    if !crate::decision::may_install(state.epoch, epoch) {
        return Err(Refusal::NotInstalled {
            current: state.epoch,
        });
    }
    let mut next = state.clone();
    next.epoch = Some(epoch);
    Ok(next)
}
