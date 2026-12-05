use std::collections::BTreeMap;

use {crate::{AllocationRecord, DisposalImage, Epoch, Owner, Position, Reason, Root, RootId, SourcePosition, State}, rtdb_budget::kernel::{DatabaseId, Name, Src}};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StateImage {
    pub database: DatabaseId,
    pub epoch: Option<Epoch>,
    pub head: Position,
    pub trim_floor: Position,
    pub source_floors: BTreeMap<Src, SourcePosition>,
    pub allocations: BTreeMap<Name, AllocationRecord>,
    pub roots: BTreeMap<RootId, Root>,
    pub ended: BTreeMap<Owner, Reason>,
    pub clips: BTreeMap<Position, Reason>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RestoreError {
    WrongDatabase,
    InvalidFloor,
    InvalidDisposal,
    InvalidClip,
    InvalidAllocation(Name),
    InvalidRoot(RootId),
    MissingRecovery,
}

impl State {
    pub fn to_image(&self) -> StateImage {
        StateImage {
            database: self.database,
            epoch: self.epoch,
            head: self.head,
            trim_floor: self.floor,
            source_floors: self.source_floors.clone(),
            allocations: self.allocations.clone(),
            roots: self.roots.clone(),
            ended: self.ended.clone(),
            clips: self.clips.clone(),
        }
    }

    /// Restore the reclamation subrecord of the atomically read ledger.
    /// The caller authenticates the envelope and verifies its provider CAS revision.
    pub fn restore(database: DatabaseId, image: StateImage) -> Result<Self, RestoreError> {
        Self::restore_image(database, image, None)
    }

    pub(crate) fn restore_image(
        database: DatabaseId,
        image: StateImage,
        disposal: Option<DisposalImage>,
    ) -> Result<Self, RestoreError> {
        if image.database != database {
            return Err(RestoreError::WrongDatabase);
        }
        if image.trim_floor > image.head {
            return Err(RestoreError::InvalidFloor);
        }
        if image.clips.iter().any(|(&rotation, &reason)| {
            rotation > image.head || !matches!(reason, Reason::Erased(erased) if erased <= rotation)
        }) {
            return Err(RestoreError::InvalidClip);
        }
        for (name, record) in &image.allocations {
            match name {
                Name::Obj(object)
                    if object.database_id == record.producer && record.digest.is_some() => {}
                Name::Key(key) if key.domain == database && record.digest.is_none() => {}
                _ => return Err(RestoreError::InvalidAllocation(name.clone())),
            }
        }
        let state = Self {
            database,
            epoch: image.epoch,
            head: image.head,
            disposal,
            floor: image.trim_floor,
            source_floors: image.source_floors,
            allocations: image.allocations,
            roots: image.roots,
            ended: image.ended,
            clips: image.clips,
        };
        for (id, root) in state.roots() {
            if crate::step::validate_target(&state, &root.target).is_err()
                || (matches!(root.owner, Owner::Recovery(_))
                    && !crate::step::is_recovery_cover(&root.target))
            {
                return Err(RestoreError::InvalidRoot(id));
            }
        }
        let recovery_expected = state.floor > 0
            || state
                .roots
                .values()
                .any(|root| matches!(root.owner, Owner::Recovery(_)));
        if let Some(disposal) = state.disposal {
            let terminal = disposal.terminal;
            if state.epoch.is_none()
                || terminal.database_id != state.database
                || terminal.final_database_position != state.head
                || state
                    .roots()
                    .any(|(_, root)| !matches!(root.owner, Owner::Fork(_)))
            {
                return Err(RestoreError::InvalidDisposal);
            }
        } else if recovery_expected && !state.has_recovery() {
            return Err(RestoreError::MissingRecovery);
        }
        Ok(state)
    }
}
