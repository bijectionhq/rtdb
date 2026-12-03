//! RTDB's versioned plaintext journal records.

mod wire;

use std::{fmt, str::FromStr};

use prost::Message;
use rtdb_types::{Anomaly, Result, kernel, rtdb_v1::Basis};
use uuid::Uuid;

use crate::PublishRecord;

const RECORD_HEADER: &[u8] = b"RTDBR\x01";

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ObjectKind {
    File,
    Manifest,
}

impl ObjectKind {
    fn path(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Manifest => "manifest",
        }
    }
}

/// A SHA-256 digest of the complete stored ciphertext identifies the expected bytes.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ObjectId {
    pub database: Uuid,
    pub kind: ObjectKind,
    pub epoch: u64,
    pub seq: u64,
    pub digest: [u8; 32],
}

impl fmt::Display for ObjectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "db/{}/{}/{}/{}/",
            self.database,
            self.kind.path(),
            self.epoch,
            self.seq
        )?;
        for byte in self.digest {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl FromStr for ObjectId {
    type Err = Anomaly;

    fn from_str(key: &str) -> Result<Self> {
        fn parse(key: &str) -> Option<ObjectId> {
            let mut parts = key.split('/');
            if parts.next()? != "db" {
                return None;
            }
            let database = parts.next()?.parse().ok()?;
            let kind = match parts.next()? {
                "file" => ObjectKind::File,
                "manifest" => ObjectKind::Manifest,
                _ => return None,
            };
            let epoch = parts.next()?.parse().ok()?;
            let seq = parts.next()?.parse().ok()?;
            let hex = parts.next()?;
            if hex.len() != 64 || !hex.is_ascii() || parts.next().is_some() {
                return None;
            }
            let mut digest = [0; 32];
            for (i, byte) in digest.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
            }
            Some(ObjectId {
                database,
                kind,
                epoch,
                seq,
                digest,
            })
        }

        parse(key)
            .filter(|id| id.to_string() == key)
            .ok_or_else(|| invalid("Expected a canonical epoch-scoped object key"))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pin {
    pub id: Uuid,
    pub manifest: ObjectId,
    /// UTC microseconds. Expiry closes admission. Unpin records release of custody.
    pub until: Option<i64>,
}

/// A private byte retention promise in one Store incarnation. The reader
/// is an opaque identity and the deadline is exclusive in UTC microseconds.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct OrderedStoreHold {
    pub basis: Basis,
    pub id: [u8; 16],
    pub reader: [u8; 32],
    pub expires_at_micros: i64,
    /// Keep the exact ordered change suffix as well as snapshot bytes.
    pub change_history: bool,
    /// The original receipt and receiver of an admitted reply. Its deadline
    /// ends new output. The ordered turn retains bytes until it drains.
    pub watch_turn: Option<OrderedStoreWatchTurn>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct OrderedStoreWatchTurn {
    pub receipt: [u8; 16],
    pub receiver: StoreWatchReceiver,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct StoreWatchReceiver {
    pub session: [u8; 16],
    pub drain_key: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreHoldChange {
    Retain(OrderedStoreHold),
    Release(OrderedStoreHold),
    DrainedWatch { turn: OrderedStoreHold, signature: [u8; 64] },
}

/// A holder's destruction grant, anchored in the fold before it reaches a key ledger, and settled once the destruction
/// it allowed is confirmed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GrantAnchor {
    Issued { ledger: String, key: GrantKey, digest: [u8; 32] },
    Settled { digest: [u8; 32] },
}

/// The key a grant condemns: one generation of a key domain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GrantKey {
    pub domain: [u8; 32],
    pub generation: u64,
}

/// The requested retention census and the ordered writer's lower time bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StorePurgeClock {
    pub census_micros: i64,
    pub lower_bound_micros: i64,
}

impl StorePurgeClock {
    pub fn covers_census(self) -> bool {
        (0..=self.lower_bound_micros.max(0)).contains(&self.census_micros)
    }
}

/// The fork a `Restored` record keeps the undone head in, and the name the control plane binds it to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptFork {
    pub child: Uuid,
    pub name: String,
}

/// All fields measured in journal positions are unsigned LSN values.
/// All wall-clock fields are UTC microseconds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Record {
    /// One batch. Storage dependencies of the resolved transactions are enumerated in `objects`.
    Tx {
        payload: Vec<u8>,
        objects: Vec<ObjectId>,
    },
    /// Files a flush or a compaction added to one table's catalog, with each output's catalog descriptor.
    Publish(PublishRecord),
    /// A catalog root covering every position through `through`.
    Announce(kernel::Announce),
    /// Files garbage collection deleted.
    Removed {
        names: Vec<kernel::ObjectName>,
    },
    Lease {
        until: i64,
    },
    Pin(Pin),
    Unpin {
        id: Uuid,
    },
    KeyRotate {
        generation: u64,
        at: u64,
    },
    Settle {
        tx_lsn: u64,
    },
    Refuse {
        tx_lsn: u64,
    },
    /// Durable post-commit clock observation for the preceding key rotation.
    KeyRetirement {
        generation: u64,
        rotation_lsn: u64,
        observed_at: i64,
        unreadable_by: Option<i64>,
        armed: bool,
    },
    WriterRelease {
        lease_until: i64,
    },
    /// Releases the writer lease while retaining this exact source position.
    HoldingRelease {
        hold: [u8; 16],
        lease_until: i64,
    },
    /// Permanently closes the stream's RTDB admission under its current writer.
    DeploymentRetirement {
        lease_until: i64,
    },
    /// Establishes the activation scope of a fresh immutable application history.
    Commissioned,
    /// Store versions are transaction positions in `since`'s incarnation.
    StorePurgeFloor {
        since: Basis,
        keep_from: u64,
    },
    StorePurgeReclaim {
        since: Basis,
        keep_from: u64,
        clock: StorePurgeClock,
    },
    StoreHold {
        change: StoreHoldChange,
        lower_bound_micros: i64,
    },
    /// No trim may reach `from` while the hold is active. It is active from
    /// this record until an `Unhold` with the same `id`, or, when `until` is
    /// set, until the writer's lower clock bound reaches it.
    Hold(Hold),
    /// Releases the active hold with the same `id`.
    Unhold {
        id: [u8; 16],
    },
    /// A sharing fork: the incarnation `child` starts from this incarnation's catalog root announced at `at`, whose top
    /// page digest is `root`.
    Fork {
        child: Uuid,
        at: u64,
        root: [u8; 32],
    },
    /// Drops the pin a `Fork` holds for `child`: the child has a registered root of its own, or has been disposed.
    ForkReleased {
        child: Uuid,
    },
    /// A fork child's first record: its basis is `parent`'s catalog root announced at `at`, pinned by its digest `root`,
    /// read as of the parent's system time `cap`, in microseconds, when the fork is at a cut below the root.
    Forked {
        parent: Uuid,
        at: u64,
        root: [u8; 32],
        cap: Option<i64>,
    },
    /// No current file is a fork ancestor's under a cap at or below `at` any more: the child has rewritten every file
    /// its caps named, so its reads skip nothing more.
    ForkMaterialized {
        at: u64,
    },
    /// Holds this database's history from system time `time`, in microseconds, under `name` until `expires`.
    /// `after` is the feed cursor a feed hold was taken from, which identifies a repeat of it.
    HistoryPin {
        name: String,
        time: i64,
        expires: i64,
        after: Option<u64>,
    },
    /// Drops the pin `name`.
    HistoryPinReleased {
        name: String,
    },
    /// Restores this database in place, at its head at position `at` whose root's top-page digest is `root`, to its
    /// batch at `position` at system time `cap`, in microseconds: every batch in `(position, at]` reads as never
    /// written, and the journal goes on. `kept` is the fork the record pins that root for, to keep the undone head
    /// under a name.
    Restored {
        cap: i64,
        position: u64,
        at: u64,
        root: [u8; 32],
        kept: Option<KeptFork>,
    },
    /// From here on, a reader needs format `version` or newer; an older reader stops at this record.
    FormatFloor {
        version: u64,
    },
    GrantAnchor(GrantAnchor),
    /// From here on, compaction keeps the versions superseded within the last `micros` of system time in the current
    /// files.
    HistoryWindow {
        micros: u64,
    },
    /// The erase that applies the erasure notice `ancestor` wrote at `position` precedes this record, and its legal
    /// deadline is no later than the notice's `erase_by`, in microseconds.
    NoticeApplied {
        ancestor: uuid::Uuid,
        position: u64,
        erase_by: i64,
    },
    /// A flush cut froze the live rows through the transaction at `tx_lsn`: later rows go to a new live segment, and
    /// the cut's `Publish` records and its `Announce`, through this record, follow.
    FlushCut {
        tx_lsn: u64,
    },
    /// Carries nothing of its own. A writer appends it when no other append follows its newest within β, so that
    /// append's keeper-witnessed interval folds into a signed entry's header.
    Beacon,
}

/// A promise to keep journal positions from `from` on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Hold {
    pub id: [u8; 16],
    pub from: u64,
    /// UTC microseconds, exclusive.
    pub until: Option<i64>,
}

impl Record {
    /// The `Publish` record of `publication`, whose outputs the descriptors `outputs` name, in order.
    pub fn publish(publication: &kernel::Publication, outputs: Vec<crate::log::proto::publication::File>) -> Result<Self> {
        PublishRecord::new(publication, outputs).map(Self::Publish)
    }

    /// The `Publish` record adding derived files to live tries: see `crate::derived_publication`.
    pub fn derived(table_oid: u32, base: kernel::Pos,
        derivations: Vec<(kernel::ObjectName, Vec<crate::log::proto::publication::DerivedFile>)>) -> Result<Self>
    {
        crate::derived_publication(table_oid, base, derivations).map(Self::Publish)
    }

    pub fn permits_fresh_restore(&self) -> bool {
        matches!(self, Self::Commissioned | Self::Lease { .. } | Self::WriterRelease { .. })
    }
}

impl Record {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let wire = wire::Record::try_from(self)?;
        Ok(encode(RECORD_HEADER, wire))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        decode::<wire::Record>(RECORD_HEADER, bytes)?.try_into()
    }
}

fn encode(header: &[u8], wire: impl Message) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(header.len() + wire.encoded_len());
    bytes.extend_from_slice(header);
    wire.encode_raw(&mut bytes);
    bytes
}

fn decode<T: Message + Default>(header: &[u8], bytes: &[u8]) -> Result<T> {
    let payload = bytes
        .strip_prefix(header)
        .ok_or_else(|| invalid("Unknown journal format or version"))?;
    T::decode(payload).map_err(|err| invalid(err.to_string()))
}

fn require_kind(id: ObjectId, kind: ObjectKind) -> Result<ObjectId> {
    if id.kind != kind {
        return Err(invalid("Unexpected storage object kind"));
    }
    Ok(id)
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::fault("rtdb.format/invalid-journal-envelope", message)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod fuzz;
