#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};

use rtdb_value::{coord::{Lsn, Version}, id::{Iid, TableRef}, timestamp::Timestamp};

pub type Time = Timestamp;
pub type Digest = [u8; 32];
pub type HoldId = u64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryFloor {
    pub position: u64,
    pub system_time: Time,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseId(pub Digest);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Coord {
    pub t: Time,
    pub ord: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    pub lo: Time,
    pub hi: Time,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Src {
    Source,
    External(String),
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Intake {
    pub src: Src,
    pub coord: Coord,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RetryKey {
    pub principal: String,
    pub key: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Cut {
    pub database_id: DatabaseId,
    pub through: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectName {
    pub database_id: DatabaseId,
    pub seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyName {
    pub domain: DatabaseId,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErasureProfile {
    Qualified,
    NoIrreversibleGuarantee,
}

/// The erasure authority supplies this grant type when a key service is opened for retirement.
///
/// One grant condemns a disposed database's entire generation series (Pass L X13-g''),
/// constructed by pass D only from a `Gone` disposal verdict.
pub trait RetirementGrant {
    fn condemned_series(&self) -> DatabaseId;
}


/// A fork family, named by the id of the database that founded it. Its lineage key seals every keyring its publications
/// use, so every fork in it opens every object any of them shares.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LineageId(pub [u8; 16]);

/// What a unit is sealed under: object `object` of the publication keyring `keyring` in the fork family `lineage`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct UnitSeal {
    pub lineage: LineageId,
    pub keyring: [u8; 16],
    pub object: u16,
}

impl UnitSeal {
    /// The publication keyring this unit's object belongs to.
    pub fn ring(&self) -> KeyringId {
        KeyringId { lineage: self.lineage, keyring: self.keyring }
    }
}

/// One publication keyring: `keyring` in the fork family `lineage`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct KeyringId {
    pub lineage: LineageId,
    pub keyring: [u8; 16],
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Name {
    Obj(ObjectName),
    Version(Version),
    Cut(Cut),
    Key(KeyName),
    Src(Intake),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EraseScope {
    pub table: TableRef,
    pub iids: Vec<Iid>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Receipt {
    Erasure {
        erase_at: Version,
        evidence: Digest,
    },
    DisposalPlan {
        database_id: DatabaseId,
        plan: Digest,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op<V> {
    Put {
        table: TableRef,
        iid: Iid,
        valid: Span,
        value: V,
    },
    Delete {
        table: TableRef,
        iid: Iid,
        valid: Span,
    },
    Erase {
        scope: EraseScope,
        bound: Version,
    },
    Floor {
        through: Version,
    },
    DropTable {
        table: TableRef,
    },
    Assert {
        predicate: Digest,
    },
    Receipt(Receipt),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Batch<V> {
    pub t: Time,
    pub ops: Vec<Op<V>>,
    pub key: Option<RetryKey>,
    pub intake: Option<Intake>,
}

impl<V> Batch<V> {
    pub fn t_c(&self) -> Time {
        self.t
    }
}

/// A catalog root's publication (SHARD-v1 §8). It has two coordinates, equal in aligned mode with offset 0.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootPublish {
    /// The version the root covers: what readers, image completeness and the live index compare against.
    pub frontier: Version,
    /// The log position of the record the root covers: the root's object name, where replay resumes, and what trim uses.
    pub through: Lsn,
    pub root: Digest,
    pub codec: u64,
    pub chain: Digest,
    pub fold: Digest,
    pub t_through: Time,
    pub reader_lease_floor: Time,
    pub writer_history_floor: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectRef {
    pub name: ObjectName,
    pub digest: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    /// The oid the database's table registry gave the table: a publication is a log record, which names no table.
    pub table_oid: u32,
    /// The catalog position the job was planned at: the log position of the record the planning catalog had folded
    /// through, which the catalog compares with its own fold positions (SHARD-v1 §11 F1, engine audit A8).
    pub base: Lsn,
    pub inputs: Vec<ObjectName>,
    /// The versions `(lo, hi]` of the live rows a flush publishes.
    pub tail: Option<(Version, Version)>,
    pub outputs: Vec<ObjectRef>,
    /// The version below which the publication closes the table's markers.
    pub drop_markers_below: Option<Version>,
    /// The version of the erase transaction the outputs absorb.
    pub absorbs_erase: Option<Version>,
    /// The compaction horizon the job was planned under: versions superseded at or before it are dropped.
    pub horizon: Option<Timestamp>,
}

/// Files garbage collection deleted; folded only by the catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Removed {
    pub names: Vec<ObjectName>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HoldTarget {
    Retention {
        names: Vec<Name>,
        cuts: Option<(Version, Option<Version>)>,
        from: Option<Version>,
    },
    FeedCursor {
        principal: Digest,
        client_id: HoldId,
        after: Version,
        until: Time,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hold {
    pub id: HoldId,
    pub target: HoldTarget,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkEdge {
    pub predecessor: Cut,
    pub evidence: Digest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub prev: Digest,
    pub replay_from: Option<Version>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kernel_coordinates_order_signed_time_before_ordinal() {
        let earlier = Coord {
            t: Timestamp(-1),
            ord: u64::MAX,
        };
        let first = Coord {
            t: Timestamp(0),
            ord: 0,
        };
        let second = Coord {
            t: Timestamp(0),
            ord: 1,
        };
        assert!(earlier < first && first < second);
    }

    #[test]
    fn kernel_empty_batch_records_system_time() {
        let batch = Batch::<()> {
            t: Timestamp(-1),
            ops: Vec::new(),
            key: None,
            intake: None,
        };
        assert_eq!(batch.t_c(), Timestamp(-1));
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Edge {
    pub name: Name,
    pub digest: Digest,
}

/// Computes an IID in the selected table from a complete typed handle.
pub trait HandleIids {
    fn iid_for_handle(&self, tag: u8, payload: &[u8]) -> Iid;
}

/// What the fold knows of the legal deadline of the erase at a position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseBy {
    /// Its deadline has passed, so its generation is due for destruction now.
    Passed,
    Due(Timestamp),
    /// The fold recorded no erase there: one inherited through a fork, before the child's own history.
    Unknown,
}

/// The log identity a submission binds: one per database, so a submission bound to another database's writer never resolves here.
pub fn log_database_id(database: [u8; 16]) -> DatabaseId {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1.log\0");
    digest.update(database);
    DatabaseId(digest.finalize().into())
}

/// The domain `DatabaseId` used for a database's catalog pages, roots, and database key series.
pub fn catalog_database_id(database: [u8; 16]) -> DatabaseId {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"rtdb.db.catalog-database-id.v1");
    digest.update(database);
    DatabaseId(digest.finalize().into())
}
