//! The two Logkeeper revisions expose the same seven-verb contract. Until
//! legacy consumers migrate, convert its scalar types and opaque genesis bytes
//! at the signed writer boundary.

use signed_journal_contract as signed;

use crate::{BoxFuture, Genesis, JournalError, Lsn, Page, Result};

pub(super) fn genesis(genesis: signed::Genesis) -> Genesis {
    Genesis::new(genesis.as_bytes().clone())
}

pub(super) fn error(error: signed::JournalError) -> JournalError {
    match error {
        signed::JournalError::Fenced { current } => JournalError::Fenced {
            current: crate::Epoch(current.0),
        },
        signed::JournalError::Conflict { head } => JournalError::Conflict { head: Lsn(head.0) },
        signed::JournalError::Trimmed { floor } => JournalError::Trimmed {
            floor: Lsn(floor.0),
        },
        signed::JournalError::TooLarge { max } => JournalError::TooLarge { max },
        signed::JournalError::Full { floor } => JournalError::Full {
            floor: Lsn(floor.0),
        },
        signed::JournalError::NotFound => JournalError::NotFound,
        signed::JournalError::Deleted => JournalError::Deleted,
        signed::JournalError::Unavailable => JournalError::Unavailable,
        signed::JournalError::Corrupted => JournalError::Corrupted,
    }
}

pub(super) fn page(page: signed::Page) -> Page {
    Page {
        floor: Lsn(page.floor.0),
        records: page
            .records
            .into_iter()
            .map(|(at, record)| (Lsn(at.0), record))
            .collect(),
        head: Lsn(page.head.0),
    }
}

pub(super) fn call<'a, T: 'a, U>(
    pending: signed::BoxFuture<'a, signed::Result<T>>,
    convert: impl FnOnce(T) -> U + Send + 'a,
) -> BoxFuture<'a, Result<U>> {
    Box::pin(async move { pending.await.map(convert).map_err(error) })
}
