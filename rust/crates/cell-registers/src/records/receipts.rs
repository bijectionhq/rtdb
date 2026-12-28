//! Lifecycle receipt identity, admission, and recorded settlement.

use crate::standing::ReceiptKey;
use rtdb_storage_encoding::ordered_hex::{hex_bytes, parse_hex_bytes};
use super::*;

/// Checked evidence for the original completion of a Resume.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeEvidence {
    pub pool: Pool,
    pub retry_key: Vec<u8>,
    pub suspension: SuspensionCut,
    pub cut: SuspensionCut,
    /// The committed packets that end at `suspension` and at `cut`. Absent only at position zero.
    #[serde(with = "crate::byte_text")]
    pub fence_sealed: Option<rtdb_log::CommittedPacket>,
    #[serde(with = "crate::byte_text")]
    pub sealed: Option<rtdb_log::CommittedPacket>,
}

/// Cell-owned sealed lifecycle outcome persisted directly in receipts (Pass C §3.5, I09-48).
/// Replaces hex-encoded protobuf bytes, `ReceiptFormat`, `WireReplies::encode` and `admits_fork`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum LifecycleOutcome {
    PoolRetired { pool: Pool, position: RoutePosition },
    PoolDraining { pool: Pool, position: RoutePosition },
    Created {
        database: Db,
        writer_epoch: u64,
        pool: Pool,
        birth_bytes: Vec<u8>,
    },
    Forked {
        child: Db,
        parent: Db,
        writer_epoch: u64,
        pool: Pool,
        birth_bytes: Vec<u8>,
    },
    Dropped {
        database: Db,
        end_position: u64,
        record: DropRecord,
    },
    Restored {
        database: Db,
        writer_epoch: u64,
        marker_position: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        receipt: Option<Box<RestoreReceipt>>,
    },
    Suspended {
        identity: SuspensionId,
        cut: SuspensionCut,
        /// The committed packet that ends at `cut`, whose proof the standing names. Absent only at position zero.
        #[serde(with = "crate::byte_text")]
        sealed: Option<rtdb_log::CommittedPacket>,
    },
    Resumed {
        identity: SuspensionId,
        successor_epoch: u64,
        evidence: Box<ResumeEvidence>,
    },
    TerminalSealed {
        database: Db,
        successor: Uuid,
        end_position: u64,
        end_version: u64,
    },
    /// A pool move's act on one pool: the source's `End{Moved}` at `end_position`, adopted by `to_pool`.
    Moved {
        database: Db,
        to_pool: Pool,
        end_position: u64,
    },
    MoveMarked { database: Db, to_pool: Pool },
    /// A pool move's receipt, once the route names `to_pool`: RTDB's route generation for that placement, which a
    /// client's pool hint takes (round 28 G3).
    PoolMoved {
        database: Db,
        to_pool: Pool,
        end_position: u64,
        route_generation: RouteGeneration,
    },
    /// A declared loss: `End{Lost}` at `end_position`, continued by the `successor`, born in `pool` at `writer_epoch`.
    ///
    /// The loss of home of a database of shards (SHARD-v2 R60 S7, H1–H5) also states the cut `C` its successor `D′` continues, the
    /// interval of the version line it undid and its cause. A loss at N = 1 states none of them, and its receipt's bytes are today's.
    Lost {
        database: Db,
        successor: Db,
        writer_epoch: u64,
        pool: Pool,
        end_position: u64,
        birth_bytes: Vec<u8>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cut: Option<LossCut>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        undone: Option<UndoneInterval>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<LostHome>,
    },
    HistoryWindowEdited {
        database: Db,
        window_secs: u64,
    },
    QuarantineCleared {
        database: Db,
    },
    Refused {
        code: String,
        message: String,
    },
    Extension(crate::extension::ExtensionPayload),
}

/// The original name, database and witnessed terms of a pending Drop.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropPlan {
    pub database: Db,
    pub name: crate::name::DatabaseName,
    pub record: DropRecord,
}

/// Who declared a loss, and when.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossStated {
    /// The principal of the operator whose call recorded the plan of the loss.
    pub stated_by: String,
    /// When that call was judged, in Unix milliseconds by the wall clock of the process that recorded it.
    pub stated_at_millis: i64,
}

/// What an operator's retry key fixes about a declared loss before anything irreversible: the lost database, the one
/// successor every call under the key uses, and the version of the lost head that the loss seal replaces.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossPlan {
    pub database: Db,
    pub pool: Pool,
    pub successor: Db,
    pub expected_version: u64,
    pub window: std::time::Duration,
    pub stated: LossStated,
}

/// One persisted idempotent lifecycle receipt (`ControlFamily::Receipt`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptRecord {
    pub request_fingerprint: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planned: Option<Db>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drop_plan: Option<DropPlan>,
    /// The first writer selected by a database-level suspension, including one ordered by a restore.
    #[serde(deserialize_with = "serde::Deserialize::deserialize")]
    pub suspension_plan: Option<SuspensionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss_plan: Option<LossPlan>,
    /// The data node that first brought this order to Control for its caller, so that a node that misused a caller's
    /// capability can be found.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brought_by: Option<rtdb_store::register::NodeId>,
    /// Whether an attempt found this receipt and went on with the order. The attempt that created the receipt then knows only
    /// of itself.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ordered_again: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<LifecycleOutcome>,
    pub issued_at_millis: i64,
}

/// The identity of one lifecycle retry record: the hex SHA-256 of the authenticated principal,
/// and the request's retry key in hex. Retry keys are scoped per principal.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryId {
    pub principal: String,
    pub key: String,
}

impl RetryId {
    pub fn new(principal: &str, key: &[u8]) -> Self {
        Self { principal: hex_bytes(&Sha256::digest(principal.as_bytes())), key: hex_bytes(key) }
    }
}
