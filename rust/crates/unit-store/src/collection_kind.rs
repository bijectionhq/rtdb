//! The kinds of record that the plaintext `collection/` family holds for one database.
//!
//! A kind is declared once, in [`collection_kinds`]: its name in a key, and what the disposal of its database does with its
//! records. The directory a record is written to, the listing it is read from and the sweep of a disposal all come from that
//! one line, and a kind without a disposition does not compile.

use rtdb_blob::{error::Result, key::ObjectKey};
use rtdb_value::ordered_hex::parse_simple_uuid;
use uuid::Uuid;

use crate::scoped_path::ScopedObjectPath;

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
    /// The mark after which no writer of the database claims an upload.
    ClaimsClosed = "claims-closed" => Kept { because: "a writer that wakes after the disposal has to find it" };
    /// The journal row of a dropped segment.
    SegmentRetirement = "segment-drops" => Settled { by: "finish_disposal, once the receipt holds the end and the lease deadline" };
    /// The proof that no key of an ended log is left.
    LogKeysRetired = "log-keys-retired" => Settled { by: "finish_disposal, with the segment journal" };
    /// Where the next pass over the segment keys starts.
    KeySweepCursor = "key-sweep" => Settled { by: "finish_disposal, with the segment journal" };
    /// Where the next pass over the segment journal starts.
    SegmentDropCursor = "segment-drop-cursor" => Settled { by: "finish_disposal, with the segment journal" };
    /// The bytes of a dropped segment that a keeper has not given up.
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
    /// The decision about the legal holds on a declared loss.
    LossHolds = "loss-holds" => Kept { because: "the decision about a loss is taken once" };
    /// The proof that a disposal was admitted and prepared.
    DisposalReady = "disposal-ready" => Kept { because: "it closes the database id after the last tombstone is gone" };
    /// The receipt of a completed disposal.
    DisposalSettled = "disposal-settled" => Kept { because: "an erase of the family needs the receipt" };
}

const ROOT: &str = "collection";

impl CollectionKind {
    /// The directory of the records of every database. Only a pass over all databases lists it.
    pub fn directory(self) -> Result<ObjectKey> { ObjectKey::new(format!("{ROOT}/{}", self.name())) }

    /// The records of `database`: the directory that holds them, or the key of the one record of a kind that has no more.
    pub fn of(self, database: Uuid) -> Result<ScopedObjectPath> {
        ScopedObjectPath::new(format!("{ROOT}/{}", self.name()), database)
    }

    /// The kind and the database that `key` names, and the name of the record in the directory of that database.
    pub fn read(key: &ObjectKey) -> Option<(Self, Uuid, Option<&str>)> {
        let (kind, rest) = key.as_str().strip_prefix(ROOT)?.strip_prefix('/')?.split_once('/')?;
        let (database, name) = match rest.split_once('/') {
            Some((database, name)) => (database, Some(name)),
            None => (rest, None),
        };
        Some((Self::named(kind)?, parse_simple_uuid(database)?, name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unit_name::KeyFamily;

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

    #[test]
    fn the_held_answer_floor_is_the_register_that_admits_no_deletion() {
        assert_eq!(CollectionKind::HeldAnswerFloor.directory().unwrap().as_str(), crate::retirement::FLOOR);
    }
}
