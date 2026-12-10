#![forbid(unsafe_code)]

use rtdb_value::{coord::{Coord, Src}, hash::Digest, coord::Version, id::{Iid, TableRef}, timestamp::Timestamp};

pub type HoldId = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseId(pub Digest);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    pub lo: Timestamp,
    pub hi: Timestamp,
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

/// The erasure authority supplies this grant type when a key service is opened for retirement.
///
/// One grant condemns a disposed database's entire generation series (Pass L X13-g''),
/// constructed by pass D only from a `Gone` disposal verdict.
pub trait RetirementGrant {
    fn condemned_series(&self) -> DatabaseId;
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
    pub t: Timestamp,
    pub ops: Vec<Op<V>>,
    pub key: Option<RetryKey>,
    pub intake: Option<Intake>,
}

impl<V> Batch<V> {
    pub fn t_c(&self) -> Timestamp {
        self.t
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectRef {
    pub name: ObjectName,
    pub digest: Digest,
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
        until: Timestamp,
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
    fn kernel_empty_batch_records_system_time() {
        let batch = Batch::<()> {
            t: Timestampstamp(-1),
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
