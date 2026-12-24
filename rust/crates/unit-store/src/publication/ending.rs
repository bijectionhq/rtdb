//! How everything that stores for a database is ended when the database is disposed of.
//!
//! A writer announces under a name that the disposal lists, asks then for the mark that ends its kind, and stores only where
//! it found none. The disposal writes the mark, lists what was announced, and ends that. So whatever is stored after the mark
//! was announced in that list, and every other write is refused before a byte is sent, however long its writer stood still.
//! Lean `RTDB.Reclaim.Provider.Fork.whatever_is_stored_was_listed`.
//!
//! [`WriterKind`] is the closed list of these writers. A kind without a mark does not compile, and neither does a
//! [`KeyFamily`] for which nobody said how its writers are ended.

use bytes::Bytes;
use rtdb_blob::{ObjectKey, error::{Error, Result}};
use rtdb_store::ObjectRead;
use rtdb_value::{error::Anomaly, ordered_hex::parse_simple_uuid};
use uuid::Uuid;

use crate::{collection_kind::CollectionKind, unit_name::{KeyFamily, exclusive_database}, unit_store::UnitStore};

/// A permanent mark of a disposal, and the moment from which it may be written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndMark {
    /// Once the database goes and nobody can miss what its own writers still hold. A drop, an unborn child and an unsealed fork
    /// reach that before the final retirement is recorded, and a declared loss only with the decision about its legal holds.
    Writers,
    /// Once no relative can need the erases that the database issued: nothing is linked to it, nothing can be linked again, and
    /// nobody reads a patch of it, also no fork beside a declared loss. Until then its erase jobs go on, because its relatives
    /// read what they store, and its relatives write there too.
    Erases,
}

impl EndMark {
    fn record(self) -> CollectionKind {
        match self {
            Self::Writers => CollectionKind::ClaimsClosed,
            Self::Erases => CollectionKind::ErasesClosed,
        }
    }
}

macro_rules! writer_kinds {
    ($($(#[$doc:meta])* $kind:ident => $mark:ident;)+) => {
        /// What stores for a database, by how it announces a write.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum WriterKind { $($(#[$doc])* $kind,)+ }

        impl WriterKind {
            pub const ALL: &'static [Self] = &[$(Self::$kind),+];

            /// The mark that ends this kind.
            pub const fn ended_by(self) -> EndMark { match self { $(Self::$kind => EndMark::$mark,)+ } }
        }
    };
}

writer_kinds! {
    /// A writer epoch or a worker under it. It claims each file.
    Epoch => Writers;
    /// A log record that names a file. It claims the file.
    LogTail => Writers;
    /// A rewrite. It claims each file.
    Rewrite => Writers;
    /// The staging of a protected payload. It records the custody first.
    StagedPayload => Writers;
    /// A birth or a checkpoint. The admission of the name of its root object announces it.
    Root => Writers;
    /// An erase job. It claims each patch and each file that it rewrites for a relative.
    EraseJob => Erases;
    /// An entry, a page, a puncture marker or the marker of a settled entry of the erase ledger. The admission of its name
    /// announces it. The writer of a relative records here which punctures its own log shows.
    EraseLedger => Erases;
    /// A progress record of an erase. The admission of its name announces it. The writer of a relative records here a root
    /// that owes an erase which is not retired.
    EraseProgress => Erases;
}

/// The writer that the admission of a name announces, by the family of the name. `None` where a claim announced it before, and
/// for a family that holds no unit and no root.
fn announced_by_name(family: KeyFamily) -> Option<WriterKind> {
    match family {
        KeyFamily::RootOfPositions => Some(WriterKind::Root),
        KeyFamily::EraseLedger => Some(WriterKind::EraseLedger),
        KeyFamily::EraseProgress => Some(WriterKind::EraseProgress),
        // The sealer claims each of these before their first byte.
        KeyFamily::Object | KeyFamily::CatalogPage | KeyFamily::ErasurePatch | KeyFamily::AdapterEvidence => None,
        // These have no admission, so this protocol does not reach them. They hold wrapped keys, digests, ids and positions.
        KeyFamily::WrappedTokenKey | KeyFamily::HeldAnswer | KeyFamily::ManifestOfIds | KeyFamily::CollectionOfNames => None,
    }
}

/// The database that a name announced by its admission belongs to.
fn owner(object: &ObjectKey) -> Result<Uuid> {
    let progress = || {
        let (_, name) = object.as_str().strip_prefix("data/")?.split_once('/')?;
        parse_simple_uuid(name.strip_prefix("erase-progress/")?.split_once('/')?.0)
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
    match store.read_object(&mark.record().of(database)?.into_key(), ObjectRead::Fresh).await {
        Ok(_) => Ok(true),
        Err(Error::MissingObject(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Refuses where the disposal of `database` ended writers of this `kind`. A caller has announced its write before it asks.
pub async fn require_open(store: &UnitStore, database: Uuid, kind: WriterKind) -> Result<()> {
    if !is_closed(store, database, kind.ended_by()).await? { return Ok(()); }
    Err(Anomaly::from_code(crate::errors::CLAIMS_CLOSED,
        format!("The database {database} is being disposed of, so nothing more is stored for it")).into())
}

/// [`require_open`] for an object whose name has just been admitted, where that admission announced it.
pub(crate) async fn require_open_name_owner(store: &UnitStore, object: &ObjectKey) -> Result<()> {
    match announced_by_name(KeyFamily::of(object)?) {
        Some(kind) => require_open(store, owner(object)?, kind).await,
        None => Ok(()),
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
            assert_eq!(announced_by_name(KeyFamily::of(&object).unwrap()), Some(kind), "{object}");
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
            for &kind in WriterKind::ALL {
                assert_eq!(require_open(&store, DATABASE, kind).await.is_err(), kind.ended_by() == mark, "{kind:?}");
                require_open(&store, OTHER, kind).await.unwrap();
            }
            for (kind, object) in names(DATABASE) {
                let sent = store.begin_create(&object).await.map(drop);
                if kind.ended_by() == mark {
                    assert_eq!(Anomaly::from(sent.unwrap_err()).code, crate::errors::CLAIMS_CLOSED, "{object}");
                    let probe = crate::retirement::RetirementProbe::begin(&store, &object).await.unwrap();
                    assert!(!probe.has_pending_send(), "{object}");
                } else {
                    sent.unwrap();
                }
            }
            for (_, object) in names(OTHER) { store.begin_create(&object).await.map(drop).unwrap(); }
        }
    }
}
