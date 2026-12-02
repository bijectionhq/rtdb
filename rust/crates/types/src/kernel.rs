#![forbid(unsafe_code)]

use crate::{Iid, TableRef, Timestamp};

pub type Time = Timestamp;
pub type Digest = [u8; 32];
pub type HoldId = u64;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Pos(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Epoch(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Incarnation(pub Digest);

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
    pub incarnation: Incarnation,
    pub through: Pos,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectName {
    pub incarnation: Incarnation,
    pub seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyName {
    pub domain: Incarnation,
    pub generation: u64,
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
    Session(Incarnation),
    Hold(HoldId),
    Fork(Incarnation),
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
        incarnation: Incarnation,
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
    Attach {
        name: String,
        incarnation: Incarnation,
        log: String,
    },
    Detach {
        name: String,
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
pub struct Announce {
    pub through: Pos,
    pub root: Digest,
    pub codec: u64,
    pub keys: Vec<KeyName>,
    pub chain: Digest,
    pub fold: Digest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectRef {
    pub name: ObjectName,
    pub digest: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    pub table: TableRef,
    pub base: Pos,
    pub inputs: Vec<ObjectName>,
    pub tail: Option<(Pos, Pos)>,
    pub outputs: Vec<ObjectRef>,
    pub drop_markers_below: Option<Pos>,
    pub absorbs_erase: Option<Pos>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TenureKind {
    Writer,
    Custody,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Claim {
    pub epoch: Epoch,
    pub tenure: TenureKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Release {
    pub to: Option<String>,
    pub retire: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hold {
    pub id: HoldId,
    pub names: Vec<Name>,
    pub cuts: Option<(Pos, Option<Pos>)>,
    pub from: Option<Pos>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lineage {
    pub predecessor: Cut,
    pub evidence: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Entry<V> {
    Batch(Batch<V>),
    Announce(Announce),
    Publish(Publication),
    Claim(Claim),
    Release(Release),
    Hold(Hold),
    Lineage(Lineage),
}

impl<V> Entry<V> {
    pub fn is_batch(&self) -> bool {
        matches!(self, Self::Batch(_))
    }

    pub fn is_announce(&self) -> bool {
        matches!(self, Self::Announce(_))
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
        assert!(!entry.is_announce());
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
                    tenure: TenureKind::Writer,
                }),
                digest: [2; 32],
            },
        };
        assert!(!frame.stored.entry.is_batch());
        assert_eq!(frame.header.replay_from, Some(Pos(2)));
    }
}
