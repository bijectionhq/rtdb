use rtdb_store::DeleteOutcome;
use {
    crate::{AllocationRecord, Edges, Epoch, Explanation, Grant, Owner, Position, ReadOutcome, Reason, Refusal, RestoreError, Root, RootId, State, StateImage, erase::{disposal::{DisposalAuthorization, TerminalReadback}, state::{EraseRestoreError, ErasureState, ErasureStateImage}}},
    rtdb_budget::kernel::{DatabaseId, Name},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DisposalImage {
    pub terminal: TerminalReadback,
    pub deadline: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TerminalStateImage {
    ledger: StateImage,
    disposal: DisposalImage,
}

impl TerminalStateImage {
    /// Assemble both parts after reading the authenticated terminal discriminator.
    pub fn from_authenticated_parts(ledger: StateImage, disposal: DisposalImage) -> Self {
        Self { ledger, disposal }
    }

    /// Encode both parts under one authenticated terminal discriminator.
    pub fn encode_with<T>(self, encode: impl FnOnce(StateImage, DisposalImage) -> T) -> T {
        encode(self.ledger, self.disposal)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TerminalState(State);

impl TerminalState {
    /// Restore the authenticated terminal ledger image.
    /// Validate the erasure subrecord from the same revision with [`Self::restore_erasure`].
    pub fn restore(database: DatabaseId, image: TerminalStateImage) -> Result<Self, RestoreError> {
        State::restore_image(database, image.ledger, Some(image.disposal)).map(Self)
    }

    /// Restore the erasure subrecord paired with this authenticated terminal snapshot.
    pub fn restore_erasure(
        &self,
        image: ErasureStateImage,
    ) -> Result<ErasureState, EraseRestoreError> {
        let marker = self.disposal();
        if image.disposal.as_ref().is_none_or(|arm| {
            arm.terminal != marker.terminal
                || !arm.deadline.acknowledged
                || arm.deadline.due_micros != marker.deadline
        }) {
            return Err(EraseRestoreError::InvalidDisposal);
        }
        ErasureState::restore_erasure(&self.0, marker.terminal.database_id, image)
    }

    pub fn to_image(&self) -> TerminalStateImage {
        TerminalStateImage::from_authenticated_parts(self.0.to_image(), self.disposal())
    }

    pub fn disposal(&self) -> DisposalImage {
        self.0
            .disposal()
            .expect("terminal ledger has a disposal marker")
    }

    /// The installed writer epoch of this terminal snapshot.
    pub fn epoch(&self) -> Epoch {
        self.0
            .epoch()
            .expect("terminal ledger has an installed epoch")
    }

    pub fn allocations(&self) -> impl Iterator<Item = (&Name, &AllocationRecord)> {
        self.0.allocations()
    }

    pub fn roots(&self) -> impl Iterator<Item = (RootId, &Root)> {
        self.0.roots()
    }

    pub fn classify(&self, root: RootId, cut: Position) -> ReadOutcome {
        crate::classify(&self.0, root, cut)
    }

    pub fn classify_session(&self, session: DatabaseId, cut: Position) -> ReadOutcome {
        crate::classify_session(&self.0, session, cut)
    }

    pub fn plan(&self, edges: &dyn Edges, candidates: &[Name]) -> Vec<Name> {
        crate::plan(&self.0, edges, candidates)
    }

    pub fn why(&self, edges: &dyn Edges, name: &Name) -> Option<Explanation> {
        crate::why(&self.0, edges, name)
    }

    pub fn grant(
        &self,
        epoch: Epoch,
        edges: &dyn Edges,
        candidates: &[Name],
    ) -> Result<(Self, Vec<Grant>), Refusal> {
        let (next, grants) = crate::grant(self.0.require_installed(epoch)?, edges, candidates);
        Ok((Self(next), grants))
    }

    pub fn retry_grant(&self, name: &Name) -> Option<Grant> {
        self.0.retry_grant(name)
    }

    pub fn install(&self, epoch: Epoch) -> Result<Self, Refusal> {
        crate::install(&self.0, epoch).map(Self)
    }

    pub fn settle(&self, grant: &Grant, outcome: DeleteOutcome) -> Result<Self, Refusal> {
        crate::settle(&self.0, grant, outcome).map(Self)
    }

    pub fn is_settled(&self, name: &Name) -> bool {
        self.0.is_settled(name)
    }

    pub fn end_fork(&self, child: DatabaseId) -> Result<Self, Refusal> {
        crate::end(&self.0, Owner::Fork(child), Reason::Released).map(Self)
    }
}

/// Propose the terminal projection using authorization for this exact snapshot.
/// The shell commits it against the same combined ledger and erasure revision.
pub fn dispose(
    state: &State,
    authorization: DisposalAuthorization<'_>,
) -> Result<TerminalState, Refusal> {
    if !authorization.authorizes(state) {
        return Err(Refusal::InvalidDisposal);
    }
    let mut next = state.clone();
    next.disposal = Some(DisposalImage {
        terminal: authorization.terminal(),
        deadline: authorization.deadline(),
    });
    for root in next.roots.values_mut() {
        if !matches!(root.owner, Owner::Fork(_)) {
            root.released.get_or_insert(Reason::Disposed);
        }
    }
    Ok(TerminalState(next))
}
