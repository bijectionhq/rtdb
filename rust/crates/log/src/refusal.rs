//! Definite refusals and unresolved mutations have different retry contracts.
use logkeeper::{Refusal, WriteError};

pub use crate::refusal_step::{MutationError, StorageRefusal};

impl From<Refusal> for StorageRefusal {
    fn from(refusal: Refusal) -> Self { Self::of(refusal) }
}

impl From<WriteError> for MutationError {
    fn from(error: WriteError) -> Self { Self::of(error) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper::Precondition;

    #[test]
    fn a_refusal_that_finds_nothing_never_says_that_there_is_no_database() {
        let refused = StorageRefusal::from(Refusal::Precondition(Precondition::NotFound)).anomaly();
        assert_eq!(refused.code, crate::errors::REFUSED_NOT_FOUND);
        assert_ne!(refused.code.detail, crate::no_head().code.detail);
    }
}
