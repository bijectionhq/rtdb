//! Definite refusals and unresolved mutations have different retry contracts.
use logkeeper::{Refusal, WriteError};

pub use crate::refusal_step::{MutationError, StorageRefusal};

impl From<Refusal> for StorageRefusal {
    fn from(refusal: Refusal) -> Self { Self::of(refusal) }
}

impl From<WriteError> for MutationError {
    fn from(error: WriteError) -> Self { Self::of(error) }
}
