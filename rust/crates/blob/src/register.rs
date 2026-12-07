use bytes::Bytes;

use crate::{
    error::Result,
    io_region::ReadContext,
    key::ObjectKey,
    object::{CreateOutcome, ReplaceOutcome, Tag},
    spaces::RegisterSpace,
};

/// Single-`get` observation of a tag-CAS register (Pass L §3.2, invariant 4).
/// Never uses a revision-0 sentinel and never spins on read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegisterState {
    Absent,
    Present { value: Bytes, witness: Tag },
}

/// Outcome of a register create or swap; on loss, carries the fresh observation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SwapOutcome {
    Swapped(Tag),
    Lost(RegisterState),
}

/// One tag-CAS register primitive over [`RegisterSpace`] (Pass L §3.2).
/// Holds bytes only and never a key: sealing composes above with `rtdb-seal::Record`.
#[derive(Clone)]
pub struct Register {
    space: RegisterSpace,
}

impl Register {
    pub fn new(space: RegisterSpace) -> Self {
        Self { space }
    }

    pub fn space(&self) -> &RegisterSpace {
        &self.space
    }

    /// Reads the register in a single `get_tagged` call.
    pub async fn read(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<RegisterState> {
        Ok(match self.space.get_tagged(key, ctx).await? {
            None => RegisterState::Absent,
            Some((value, witness)) => RegisterState::Present { value, witness },
        })
    }

    /// Creates an absent register; on loss, returns the fresh observation.
    pub async fn create(&self, key: &ObjectKey, value: Bytes) -> Result<SwapOutcome> {
        match self.space.create(key, value).await? {
            CreateOutcome::Created(tag) => Ok(SwapOutcome::Swapped(tag)),
            CreateOutcome::Occupied => {
                Ok(SwapOutcome::Lost(self.read(key, &ReadContext::foreground()).await?))
            }
        }
    }

    /// Swaps a present register conditioned on `expected`; on loss, returns the fresh observation.
    pub async fn swap(
        &self,
        key: &ObjectKey,
        expected: &Tag,
        value: Bytes,
    ) -> Result<SwapOutcome> {
        match self.space.replace(key, expected, value).await? {
            ReplaceOutcome::Replaced(tag) => Ok(SwapOutcome::Swapped(tag)),
            ReplaceOutcome::Conflict => {
                Ok(SwapOutcome::Lost(self.read(key, &ReadContext::foreground()).await?))
            }
        }
    }

    /// Total conditional removal of an observed register value (`delete_tagged` is baseline).
    /// Returns `true` if this call deleted the observed value or confirmed it absent, `false` if a newer tag won.
    pub async fn remove(&self, key: &ObjectKey, observed: &Tag) -> Result<bool> {
        self.space.delete_tagged(key, observed).await
    }
}
