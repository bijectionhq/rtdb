#![forbid(unsafe_code)]

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}, timestamp::Timestamp};
use rtdb_value::{zone::ZoneId, coord::{Lsn, Version}};

pub type Time = Timestamp;
pub type Digest = [u8; 32];
pub type HoldId = u64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryFloor {
    pub position: u64,
    pub system_time: Time,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Epoch(pub u64);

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Selector {
    Default,
    All,
    At(Time),
    FromTo { from: Time, to: Time },
    Between { from: Time, to: Time },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Basis {
    pub cut: Version,
    pub seen: Version,
    pub cap: Time,
    pub valid: Selector,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelScope {
    pub read: BTreeSet<Vec<u8>>,
    pub write: BTreeSet<Vec<u8>>,
}

impl LabelScope {
    pub fn main_read_database_id(&self, database_database_id: [u8; 16]) -> [u8; 16] {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"rtdb.v1/main-merged-visibility");
        hash.update(&database_database_id);
        for label in &self.read {
            hash.update(&(label.len() as u64).to_be_bytes());
            hash.update(label);
        }
        hash.finalize()[..16].try_into().expect("SHA-256 contains 16 bytes")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ctx {
    pub zone: ZoneId,
    pub labels: LabelScope,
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
pub trait RetirementGrant {
    fn condemned_key(&self) -> KeyName;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Owner {
    Session(DatabaseId),
    Hold(HoldId),
    Fork(DatabaseId),
    Recovery(Version),
    Head,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AuthorityKind {
    Writer,
    Custody,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Claim {
    pub epoch: Epoch,
    pub authority: AuthorityKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Release {
    pub to: Option<String>,
    pub retire: bool,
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Entry<V> {
    Batch(Batch<V>),
    RootPublish(RootPublish),
    Publish(Publication),
    Removed(Removed),
    Claim(Claim),
    Release(Release),
    Hold(Hold),
    Lineage(ForkEdge),
}

impl<V> Entry<V> {
    pub fn is_batch(&self) -> bool {
        matches!(self, Self::Batch(_))
    }

    pub fn is_publish(&self) -> bool {
        matches!(self, Self::RootPublish(_))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub prev: Digest,
    pub replay_from: Option<Version>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredEntry<V> {
    pub entry: Entry<V>,
    pub digest: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Framed<V> {
    pub at: Version,
    pub header: Header,
    pub stored: StoredEntry<V>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kernel_basis_and_context_retain_read_admission_inputs() {
        let basis = Basis {
            cut: Version(5),
            seen: Version(9),
            cap: Timestamp(-7),
            valid: Selector::At(Timestamp(15)),
        };
        let labels = LabelScope {
            read: BTreeSet::from([vec![1]]),
            write: BTreeSet::from([vec![2]]),
        };
        let ctx = Ctx {
            zone: ZoneId::parse("UTC").unwrap(),
            labels: labels.clone(),
        };
        assert_eq!(basis.seen, Version(9));
        assert_eq!(basis.cut, Version(5));
        assert_eq!(basis.cap, Timestamp(-7));
        assert_eq!(basis.valid, Selector::At(Timestamp(15)));
        assert_eq!(ctx.labels, labels);
    }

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
    fn kernel_erasure_receipts_are_batch_operations() {
        let entry = Entry::<()>::Batch(Batch {
            t: Timestamp(1),
            ops: vec![Op::Receipt(Receipt::Erasure {
                erase_at: Version(1),
                evidence: [0; 32],
            })],
            key: None,
            intake: None,
        });
        assert!(entry.is_batch());
        assert!(!entry.is_publish());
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

    #[test]
    fn kernel_control_frames_have_replay_headers() {
        let frame = Framed::<()> {
            at: Version(4),
            header: Header {
                prev: [1; 32],
                replay_from: Some(Version(2)),
            },
            stored: StoredEntry {
                entry: Entry::Claim(Claim {
                    epoch: Epoch(3),
                    authority: AuthorityKind::Writer,
                }),
                digest: [2; 32],
            },
        };
        assert!(!frame.stored.entry.is_batch());
        assert_eq!(frame.header.replay_from, Some(Version(2)));
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Edge {
    pub name: Name,
    pub digest: Digest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Settled {
    Deleted,
    ConclusivelyAbsent,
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
