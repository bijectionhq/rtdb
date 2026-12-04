#![forbid(unsafe_code)]

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{Anomaly, Iid, Result, TableRef, Timestamp};
use crate::ZoneId;

pub type Time = Timestamp;
pub type Digest = [u8; 32];
pub type HoldId = u64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryFloor {
    pub position: u64,
    pub system_time: Time,
}

/// The deepest fork chain a database may sit at the end of (SPEC r4 §8 limit 18): a fork past it is refused.
pub const MAX_FORK_DEPTH: u32 = 8;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Pos(pub u64);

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
    pub through: Pos,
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
    pub cut: Pos,
    pub seen: Pos,
    pub cap: Time,
    pub valid: Selector,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelScope {
    pub read: BTreeSet<Vec<u8>>,
    pub write: BTreeSet<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ctx {
    pub zone: ZoneId,
    pub labels: LabelScope,
}

/// A v1 basis token identifying a position within a database id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename = "Basis")]
pub struct WireBasis {
    database_id: [u8; 16],
    position: u64,
}

impl WireBasis {
    pub const WIDTH: usize = 24;

    pub fn new(database_id: [u8; 16], position: u64) -> Self {
        Self {
            database_id,
            position,
        }
    }

    pub fn database_id(self) -> [u8; 16] {
        self.database_id
    }

    pub fn position(self) -> u64 {
        self.position
    }

    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        let mut bytes = [0; Self::WIDTH];
        bytes[..16].copy_from_slice(&self.database_id);
        bytes[16..].copy_from_slice(&self.position.to_be_bytes());
        bytes
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let (database_id, rest) = bytes.split_first_chunk::<16>().ok_or_else(invalid_basis)?;
        let position = rest.try_into().map_err(|_| invalid_basis())?;
        Ok(Self::new(*database_id, u64::from_be_bytes(position)))
    }
}

fn invalid_basis() -> Anomaly {
    Anomaly::incorrect("rtdb/invalid-basis", "Invalid basis encoding")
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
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
    Pos(Pos),
    Cut(Cut),
    Key(KeyName),
    Src(Intake),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Owner {
    Session(DatabaseId),
    Hold(HoldId),
    Fork(DatabaseId),
    Recovery(Pos),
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
        erase_at: Pos,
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
        bound: Pos,
    },
    Floor {
        through: Pos,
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootPublish {
    pub through: Pos,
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
    pub base: Pos,
    pub inputs: Vec<ObjectName>,
    pub tail: Option<(Pos, Pos)>,
    pub outputs: Vec<ObjectRef>,
    pub drop_markers_below: Option<Pos>,
    pub absorbs_erase: Option<Pos>,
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
        cuts: Option<(Pos, Option<Pos>)>,
        from: Option<Pos>,
    },
    FeedCursor {
        principal: Digest,
        client_id: HoldId,
        after: Pos,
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
    pub replay_from: Option<Pos>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredEntry<V> {
    pub entry: Entry<V>,
    pub digest: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Framed<V> {
    pub at: Pos,
    pub header: Header,
    pub stored: StoredEntry<V>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kernel_basis_and_context_retain_read_admission_inputs() {
        let basis = Basis {
            cut: Pos(5),
            seen: Pos(9),
            cap: Timestamp(-7),
            valid: Selector::At(Timestamp(15)),
        };
        let labels: crate::rtdb_v1::LabelScope = LabelScope {
            read: BTreeSet::from([vec![1]]),
            write: BTreeSet::from([vec![2]]),
        };
        let ctx = Ctx {
            zone: ZoneId::parse("UTC").unwrap(),
            labels: labels.clone(),
        };
        assert_eq!(basis.seen, Pos(9));
        assert_eq!(basis.cut, Pos(5));
        assert_eq!(basis.cap, Timestamp(-7));
        assert_eq!(basis.valid, Selector::At(Timestamp(15)));
        assert_eq!(ctx.labels, labels);
    }

    #[test]
    fn kernel_wire_basis_keeps_v1_encoding() {
        let database_id = [42; 16];
        let position = 0x0102_0304_0506_0708;
        let token: crate::rtdb_v1::Basis = WireBasis::new(database_id, position);
        let expected = database_id.into_iter().chain(1..=8).collect::<Vec<_>>();
        assert_eq!(token.to_bytes().as_slice(), expected);
        assert_eq!(WireBasis::from_bytes(&expected).unwrap(), token);
        assert!(WireBasis::from_bytes(&expected[..23]).is_err());
        assert_eq!(
            serde_json::to_value(token).unwrap(),
            serde_json::json!({"database_id": database_id, "position": position}),
        );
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
                erase_at: Pos(1),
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
            at: Pos(4),
            header: Header {
                prev: [1; 32],
                replay_from: Some(Pos(2)),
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
        assert_eq!(frame.header.replay_from, Some(Pos(2)));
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
