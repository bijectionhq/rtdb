//! The kinds of record that the plaintext `collection/` family holds for one database.
//!
//! A kind is declared once, in [`collection_kinds`]: its name in a key, and what the disposal of its database does with its
//! records. The directory a record is written to, the listing it is read from and the sweep of a disposal all come from that
//! one line, and a kind without a disposition does not compile.

#[path = "collection_kind_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod collection_kind_step;

use rtdb_blob::{error::{Error, Result}, key::ObjectKey};
use rtdb_value::ordered_hex::parse_simple_uuid;
use uuid::Uuid;

use crate::{scoped_path::ScopedObjectPath, unit_name::KeyFamily};

/// What the disposal of a database does with its records of one kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnDisposal {
    /// The object sweep deletes them, and the database is not gone while one is left.
    Swept,
    /// A step with a condition of its own deletes them. The sweep must not: it would delete a record that is still owed.
    Settled { by: &'static str },
    /// They stay after the database is gone.
    Kept { because: &'static str },
}

macro_rules! collection_kinds {
    ($($(#[$doc:meta])* $kind:ident = $name:literal => $disposal:expr;)+) => {
        /// One kind of record at `collection/<name>/<database>`, or in that directory.
        /// The records of `collection/object-admission` belong to a stored name and to no database, so they are no kind here.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum CollectionKind { $($(#[$doc])* $kind,)+ }

        impl CollectionKind {
            pub const ALL: &'static [Self] = &[$(Self::$kind),+];

            /// The part of a key that names this kind.
            pub const fn name(self) -> &'static str { match self { $(Self::$kind => $name,)+ } }

            pub const fn on_disposal(self) -> OnDisposal { match self { $(Self::$kind => $disposal,)+ } }

            fn named(name: &str) -> Option<Self> { match name { $($name => Some(Self::$kind),)+ _ => None } }
        }
    };
}

use OnDisposal::{Kept, Settled, Swept};

collection_kinds! {
    /// The root register.
    RootRegister = "roots" => Swept;
    /// What a published root no longer names.
    Retirement = "retired" => Swept;
    /// What the disposed database itself no longer names.
    FinalRetirement = "final-retirement" => Swept;
    /// The claim of an upload.
    Claim = "claims" => Swept;
    /// The mark after which nothing is stored for the database by its own writers.
    ClaimsClosed = "claims-closed" => Kept { because: "a writer that wakes after the disposal has to find it" };
    /// The mark after which nothing is stored for an erase that the database issued.
    ErasesClosed = "erases-closed" => Kept { because: "an erase job that wakes after the disposal has to find it" };
    /// The journal row of a dropped segment.
    SegmentRetirement = "segment-drops" => Settled { by: "finish_disposal, once the receipt holds the end and the lease deadline" };
    /// The proof that no key of an ended log is left.
    LogKeysRetired = "log-keys-retired" => Settled { by: "finish_disposal, with the segment journal" };
    /// Where the next pass over the segment keys starts.
    KeySweepCursor = "key-sweep" => Settled { by: "finish_disposal, with the segment journal" };
    /// Where the next pass over the segment journal starts.
    SegmentDropCursor = "segment-drop-cursor" => Settled { by: "finish_disposal, with the segment journal" };
    /// A collector cannot consume the page that lets the writer forget its oldest settled segment.
    WriterDropCursor = "writer-drop-cursor" => Settled { by: "finish_disposal, with the segment journal" };
    /// Registration closes permanently before the keeper journal is swept.
    KeeperRegistration = "keeper-registration" => Kept { because: "a delayed handover must observe closure after the journal is gone" };
    /// The members of a segment and the final answer of each, retained across delayed handovers.
    KeeperJournal = "keeper-journal" => Settled { by: "disposal or ended-node cleanup, after sealing keeper registration" };
    /// An outstanding entry in the keeper journal, indexed by pool.
    KeeperRelease = "keeper-release" => Settled { by: "settle_keeper_release, once every keeper gave the bytes up" };
    /// The key custody of a staged page.
    StagedPayload = "staged-payload" => Settled { by: "retire_staged_payload, once both regions hold the puncture" };
    /// The hint that a database may owe segment work.
    SegmentDemand = "segment-demand" => Settled { by: "segment_collection_due, once no segment is pending" };
    /// The mark of a disposal under way.
    Tombstone = "tombstone" => Settled { by: "forget_tombstones, once the disposal is ready" };
    /// The lease deadlines of punctured keys.
    RetiredKeyLeases = "retired-key-leases" => Kept { because: "the sealed row refuses a later registration" };
    /// The floor of the held answers.
    HeldAnswerFloor = "held-answer-floor" => Kept { because: "without it the fence would start again at generation zero" };
    /// The decision about the retention holds on a declared loss.
    LossHolds = "loss-holds" => Kept { because: "the decision about a loss is taken once" };
    /// The proof that a disposal was admitted and prepared.
    DisposalReady = "disposal-ready" => Kept { because: "it closes the database id after the last tombstone is gone" };
    /// The receipt of a completed disposal.
    DisposalSettled = "disposal-settled" => Kept { because: "an erase of the family needs the receipt" };
}

const ROOT: &str = "collection";

/// Secondary scheduling names belong to a pool. Only the database index and its journal
/// decide what is owed. A sealed database permits any worker to remove either index.
pub struct KeeperWork;

impl KeeperWork {
    const PREFIX: &'static str = "collection/keeper-work";

    pub fn directory() -> Result<ObjectKey> { ObjectKey::new(Self::PREFIX) }

    pub fn pool(name: &str) -> Result<ObjectKey> {
        if name.is_empty() || name.contains('/') { return Err(Error::InvalidKey(name.to_owned())); }
        ObjectKey::new(format!("{}/{name}", Self::PREFIX))
    }

    pub fn key(pool: &str, database: Uuid, segment: Uuid) -> Result<ObjectKey> {
        ObjectKey::new(format!("{}/{}/{}", Self::pool(pool)?, database.simple(), segment.simple()))
    }

    pub fn read(key: &ObjectKey) -> Option<(&str, Uuid, Uuid)> {
        let name = key.as_str().strip_prefix(Self::PREFIX)?.strip_prefix('/')?;
        let (pool, ids) = name.split_once('/')?;
        let (database, segment) = ids.split_once('/')?;
        if pool.is_empty() { return None; }
        Some((pool, parse_simple_uuid(database)?, parse_simple_uuid(segment)?))
    }
}

impl CollectionKind {
    /// The directory of the records of every database. Only a pass over all databases lists it.
    pub fn directory(self) -> Result<ObjectKey> { ObjectKey::new(format!("{ROOT}/{}", self.name())) }

    /// The records of `database`: the directory that holds them, or the key of the one record of a kind that has no more.
    pub fn of(self, database: Uuid) -> Result<ScopedObjectPath> {
        ScopedObjectPath::new(format!("{ROOT}/{}", self.name()), database)
    }

    /// The kind and the database that `key` names, and the name of the record in the directory of that database.
    pub fn read(key: &ObjectKey) -> Option<(Self, Uuid, Option<&str>)> {
        use collection_kind_step::{boundary, database_start, kind_start, record, record_offset};

        let tail = key.as_str().strip_prefix(ROOT)?;
        let path = tail.get(kind_start(tail.as_bytes())? ..)?;
        let end = boundary(path.as_bytes());
        let kind = Self::named(path.get(..end)?);
        let rest = path.get(database_start(end, path.len())? ..)?;
        let end = boundary(rest.as_bytes());
        let name = match record_offset(end, rest.len())? {
            Some(start) => Some(rest.get(start..)?),
            None => None,
        };
        record(kind, parse_simple_uuid(rest.get(..end)?), name)
    }
}

/// Refuses to delete a record that its declaration keeps, and one of no declared kind. The two register deletions of
/// [`UnitStore`](crate::unit_store::UnitStore) ask this themselves, so no caller can forget it. It says that such a record can
/// be deleted at all. Why this one goes now is for its owner to decide.
pub(crate) fn require_removable(family: KeyFamily, key: &ObjectKey) -> Result<()> {
    if family != KeyFamily::CollectionOfNames { return Ok(()); }
    if KeeperWork::read(key).is_some() { return Ok(()); }
    match CollectionKind::read(key).map(|(kind, ..)| kind.on_disposal()) {
        Some(Swept | Settled { .. }) => Ok(()),
        Some(Kept { because }) => Err(Error::Unsupported(format!("The record {key} is never deleted: {because}"))),
        None => Err(Error::Unsupported(format!("The record {key} is of no declared kind, so it is kept"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: Uuid = Uuid::from_u128(1);

    #[test]
    fn a_key_of_every_kind_reads_back_as_its_kind_database_and_name() {
        for &kind in CollectionKind::ALL {
            let directory = kind.of(OWN).unwrap();
            assert_eq!(directory.to_string(), format!("collection/{}/{}", kind.name(), OWN.simple()));
            assert!(directory.key().is_under(&kind.directory().unwrap()));
            assert_eq!(CollectionKind::read(directory.key()), Some((kind, OWN, None)));
            let record = directory.object("a/b").unwrap();
            assert_eq!(CollectionKind::read(&record), Some((kind, OWN, Some("a/b"))));
            assert_eq!(KeyFamily::of(&record).unwrap(), KeyFamily::CollectionOfNames);
        }
    }

    #[test]
    fn a_key_of_no_kind_or_no_database_is_refused() {
        let own = OWN.simple();
        for key in [format!("collection/unknown/{own}"), format!("collection/object-admission/{own}"), "collection/roots/x".into(),
            format!("collection/roots/{OWN}"), "collection/roots".into(), format!("collections/roots/{own}")] {
            assert_eq!(CollectionKind::read(&ObjectKey::new(key.as_str()).unwrap()), None, "{key}");
        }
    }

    #[tokio::test]
    async fn only_a_complete_keeper_work_name_is_removable() {
        let store = crate::memory::units();
        let key = KeeperWork::key("pool", OWN, Uuid::nil()).unwrap();
        assert_eq!(KeeperWork::read(&key), Some(("pool", OWN, Uuid::nil())));
        assert!(KeeperWork::pool("pool/other").is_err());
        store.put(&key, bytes::Bytes::new()).await.unwrap();
        store.delete(&key).await.unwrap();
        let partial = KeeperWork::pool("pool").unwrap();
        assert!(matches!(store.delete(&partial).await, Err(Error::Unsupported(_))));
    }

    #[tokio::test]
    async fn the_store_deletes_no_record_that_its_kind_keeps_and_none_of_an_unknown_kind() {
        let store = crate::memory::units();
        for &kind in CollectionKind::ALL {
            if kind == CollectionKind::HeldAnswerFloor { continue; }
            let key = kind.of(OWN).unwrap().into_key();
            store.put(&key, bytes::Bytes::from_static(b"record")).await.unwrap();
            let (_, tag) = store.get_tagged(&key).await.unwrap().unwrap();
            if matches!(kind.on_disposal(), Kept { .. }) {
                assert!(matches!(store.delete(&key).await, Err(Error::Unsupported(_))), "{key}");
                assert!(matches!(store.delete_tagged(&key, &tag).await, Err(Error::Unsupported(_))), "{key}");
                assert!(store.get_tagged(&key).await.unwrap().is_some(), "{key}");
            } else {
                assert!(store.delete_tagged(&key, &tag).await.unwrap().is_deleted(), "{key}");
            }
        }
        let unknown = ObjectKey::new(format!("collection/unknown/{}", OWN.simple())).unwrap();
        store.put(&unknown, bytes::Bytes::from_static(b"record")).await.unwrap();
        assert!(matches!(store.delete(&unknown).await, Err(Error::Unsupported(_))));
    }

    #[test]
    fn the_held_answer_floor_is_the_register_that_admits_no_deletion() {
        assert_eq!(CollectionKind::HeldAnswerFloor.directory().unwrap().as_str(), crate::retirement::FLOOR);
    }
}
