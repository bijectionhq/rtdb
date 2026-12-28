//! How everything that stores for a database is ended when the database is disposed of.
//!
//! A writer announces under a name that the disposal lists, asks then for the mark that ends its kind, and stores only where
//! it found none. The disposal writes the mark, lists what was announced, and ends that. So whatever is stored after the mark
//! was announced in that list, and every other write is refused before a byte is sent, however long its writer stood still.
//! Lean `RTDB.Reclaim.Provider.Fork.whatever_is_stored_was_listed`.
//!
//! [`WriterKind`] is the closed list of these writers, and `announcement` says for each [`KeyFamily`] how its writers announce.

use bytes::Bytes;
use rtdb_blob::{ObjectKey, error::{Error, Result}};
use rtdb_store::ObjectRead;
use {rtdb_value::error::Anomaly, rtdb_storage_encoding::ordered_hex::parse_simple_uuid};
use uuid::Uuid;

pub use super::writer_kind::{EndMark, WriterKind};
use super::writer_kind::{Announcement, announcement};
use crate::{collection_kind::CollectionKind, unit_name::{KeyFamily, exclusive_database}, unit_store::{UnitStore, found}};

#[path = "ending_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ending_step;

impl EndMark {
    fn record(self) -> CollectionKind {
        match self {
            Self::Writers => CollectionKind::ClaimsClosed,
            Self::Erases => CollectionKind::ErasesClosed,
        }
    }
}

/// The database that a name announced by its admission belongs to.
fn owner(object: &ObjectKey) -> Result<Uuid> {
    let progress = || {
        let key = object.as_str();
        let domain = key.get(ending_step::after_data(key.as_bytes())?..)?;
        let name = domain.get(ending_step::after_domain(domain.as_bytes())?..)?;
        let tail = name.get(ending_step::after_progress(name.as_bytes())?..)?;
        parse_simple_uuid(tail.get(..ending_step::owner_end(tail.as_bytes())?)?)
    };
    exclusive_database(object).or_else(progress).ok_or_else(|| Error::InvalidKey(object.to_string()))
}

/// Refuses every later write of the kinds that `mark` ends, for ever. The caller knows that the moment of `mark` has come, and
/// lists what was announced after this.
pub async fn close(store: &UnitStore, database: Uuid, mark: EndMark) -> Result<()> {
    store.put(&mark.record().of(database)?.into_key(), Bytes::from_static(&[1])).await
}

/// Whether `mark` is written. The provider is asked, and an answer that does not come is no answer.
pub async fn is_closed(store: &UnitStore, database: Uuid, mark: EndMark) -> Result<bool> {
    Ok(found(store.read_object(&mark.record().of(database)?.into_key(), ObjectRead::Fresh).await)?.is_some())
}

/// Refuses where the disposal of `database` ended writers of this `kind`. A caller has announced its write before it asks.
pub async fn require_open(store: &UnitStore, database: Uuid, kind: WriterKind) -> Result<()> {
    if !is_closed(store, database, kind.ended_by()).await? { return Ok(()); }
    Err(Anomaly::from_code(crate::errors::CLAIMS_CLOSED,
        format!("The database {database} is being disposed of, so nothing more is stored for it")).into())
}

/// [`require_open`] for an object whose name has just been admitted, where that admission announced it.
pub(crate) async fn require_open_name_owner(store: &UnitStore, object: &ObjectKey) -> Result<()> {
    match announcement(KeyFamily::of(object)?) {
        Announcement::Name(kind) => require_open(store, owner(object)?, kind).await,
        // A claim asked for the mark before the name was admitted.
        Announcement::Claim | Announcement::Nothing => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DATABASE: Uuid = Uuid::from_u128(1);
    const OTHER: Uuid = Uuid::from_u128(2);

    fn names(database: Uuid) -> [(WriterKind, ObjectKey); 8] {
        let id = database.simple();
        [
            (WriterKind::Root, format!("db/{database}/roots/00000000000000000001")),
            (WriterKind::EraseLedger, format!("data/d/erase-ledger/{id}/0000000000000001")),
            (WriterKind::EraseLedger, format!("data/d/erase-ledger/pages/{id}/0000000000000001/00000001.00000001")),
            (WriterKind::EraseLedger, format!("data/d/erase-ledger/punctured/{id}/0000000000000001/{}", Uuid::from_u128(9).simple())),
            (WriterKind::EraseLedger, format!("data/d/erase-ledger/settled/{id}/fffffffffffffffe.0000000000000001")),
            (WriterKind::EraseLedger, format!("data/d/erase-ledger/closed/{id}/0000000000000001")),
            (WriterKind::EraseLedger, format!("data/d/erase-ledger/closed-pages/{id}/{}/filter", Uuid::from_u128(9).simple())),
            (WriterKind::EraseProgress, format!("data/d/erase-progress/{id}/0000000000000001/{}", "ab".repeat(32))),
        ].map(|(kind, name)| (kind, ObjectKey::new(name).unwrap()))
    }

    #[test]
    fn a_name_that_announces_a_write_says_whose_it_is() {
        for (kind, object) in names(DATABASE) {
            assert_eq!(announcement(KeyFamily::of(&object).unwrap()), Announcement::Name(kind), "{object}");
            assert_eq!(owner(&object).unwrap(), DATABASE, "{object}");
        }
        for nobodys in ["db/d/roots/1", "data/d/erase-ledger/a/9", "data/d/erase-progress/a/9/0"] {
            assert!(owner(&ObjectKey::new(nobodys).unwrap()).is_err(), "{nobodys}");
        }
    }

    /// Each mark refuses its own kinds alone, for its own database alone. A refused name keeps no send, so its close waits for none.
    #[tokio::test]
    async fn a_mark_refuses_exactly_the_kinds_that_it_ends_and_a_refused_name_owes_no_send() {
        for mark in [EndMark::Writers, EndMark::Erases] {
            let store = crate::memory::units();
            for _ in 0..2 { close(&store, DATABASE, mark).await.unwrap(); }
            for kind in WriterKind::ALL {
                assert_eq!(require_open(&store, DATABASE, kind).await.is_err(), kind.ended_by() == mark, "{kind:?}");
                require_open(&store, OTHER, kind).await.unwrap();
            }
            for (kind, object) in names(DATABASE) {
                let sent = store.store_announced(&object, async { Ok(()) }).await;
                if kind.ended_by() == mark {
                    assert_eq!(Anomaly::from(sent.unwrap_err()).code, crate::errors::CLAIMS_CLOSED, "{object}");
                    let probe = crate::retirement::RetirementProbe::begin(&store, &object).await.unwrap();
                    assert!(!probe.has_pending_send(), "{object}");
                } else {
                    sent.unwrap();
                }
            }
            for (_, object) in names(OTHER) { store.store_announced(&object, async { Ok(()) }).await.unwrap(); }
        }
    }
}
