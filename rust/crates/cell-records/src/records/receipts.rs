//! Lifecycle receipt identity, admission, and recorded settlement.

use crate::standing::ReceiptKey;
use super::*;

/// Checked evidence for the original completion of a Resume.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeEvidence {
    pub pool: Pool,
    pub retry_key: Vec<u8>,
    pub suspension: SuspensionCut,
    pub cut: SuspensionCut,
    pub fence_sealed: Option<Vec<u8>>,
    pub sealed: Option<Vec<u8>>,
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
    ForkDiscarded {
        child: Db,
        pool: Pool,
        fence: ForkDiscardFence,
    },
    Dropped {
        database: Db,
        end_position: u64,
        record: DropRecord,
    },
    Restored {
        database: Db,
        writer_epoch: u64,
        kept: Option<Db>,
        marker_position: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        receipt: Option<Box<RestoreReceipt>>,
    },
    Suspended {
        identity: SuspensionId,
        cut: SuspensionCut,
        /// The exact seal of the batch holding `cut`, as the standing keeps it. Absent only at position zero.
        sealed: Option<Vec<u8>>,
    },
    Resumed {
        identity: SuspensionId,
        successor_epoch: u64,
        resumed_position: u64,
        evidence: Box<ResumeEvidence>,
    },
    TerminalSealed {
        database: Db,
        successor: Uuid,
        end_position: u64,
        end_version: u64,
    },
    TerminalSplit {
        database: Db,
        children: Vec<(Db, [u8; 32])>,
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
    /// What a decision about the legal holds on a lost log's remains came to. No receipt keeps it: its own record does.
    LossHolds(rtdb_reclaim_ledger::collection::LossHoldsAnswer),
    CensusRegisterEdited {
        database: Db,
    },
    Refused {
        code: String,
        message: String,
    },
    Extension(crate::extension::ExtensionPayload),
}

impl LifecycleOutcome {
    /// True iff this receipt admits attaching `child` (replaces wire-byte `ReceiptFormat::admits_fork`).
    pub fn admits_fork(&self, child: Db) -> bool {
        matches!(self, Self::Forked { child: recorded, .. } if *recorded == child)
    }
}

/// The one wire identity shared by fork preparation, attach, and discard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkRetryKey {
    issued_at_millis: rtdb_store::register::Millis,
    nonce: [u8; 24],
}

impl ForkRetryKey {
    pub fn from_wire(bytes: &[u8]) -> Result<Self> {
        let parts = bytes.split_first_chunk::<8>().and_then(|(issued, nonce)| Some((issued, <[u8; 24]>::try_from(nonce).ok()?)));
        let Some((issued, nonce)) = parts else {
            return Err(Anomaly::from_code(crate::errors::FORK_RETRY_TIME, "A fork retry key is 32 bytes"));
        };
        let issued_at_millis = i64::from_be_bytes(*issued);
        if issued_at_millis < 0 {
            return Err(Anomaly::from_code(crate::errors::FORK_RETRY_TIME, "A fork retry key uses a nonnegative Unix millisecond timestamp"));
        }
        Ok(Self { issued_at_millis, nonce })
    }

    pub fn wire_bytes(self) -> [u8; 32] {
        let mut bytes = [0; 32];
        bytes[..8].copy_from_slice(&self.issued_at_millis.to_be_bytes());
        bytes[8..].copy_from_slice(&self.nonce);
        bytes
    }

    pub fn receipt_key(self, principal: &str) -> ReceiptKey {
        ReceiptKey {
            issued_at_millis: self.issued_at_millis,
            principal: principal.to_owned(),
            key: hex_lower(&self.wire_bytes()),
        }
    }

    /// The receipt key of the fork's discard. A caller sends the discard under the fork's own key, whose receipt keeps the
    /// fork, so the discard keeps its answer under a key of its own.
    pub fn discard_receipt_key(self, principal: &str) -> ReceiptKey {
        let fork = self.receipt_key(principal);
        ReceiptKey { key: format!("discard-{}", fork.key), ..fork }
    }

    /// The fork retry key `reservation` was derived from, when it is exactly one fork reservation's receipt key.
    pub fn of_reservation(reservation: &ReceiptKey) -> Option<Self> {
        let hex = reservation.key.as_bytes();
        if hex.len() != 64 {
            return None;
        }
        let mut wire = [0; 32];
        for (byte, pair) in wire.iter_mut().zip(hex.chunks_exact(2)) {
            *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
        }
        let key = Self::from_wire(&wire).ok()?;
        (key.receipt_key(&reservation.principal) == *reservation).then_some(key)
    }
}

/// The original name, database and witnessed terms of a pending Drop.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropPlan {
    pub database: Db,
    pub name: crate::name::DatabaseName,
    pub record: DropRecord,
}

/// What the operator who declares a loss answers about legal holds. The commits after the surviving point exist nowhere
/// else. RTDB keeps no record of the holds in force, so it records the answer and judges nothing. The answer releases nothing:
/// what is left of the lost log stays until a later decision about exactly this loss
/// ([`rtdb_reclaim_ledger::collection::LossHolds`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LossHolds {
    /// The operator looked, and no legal hold is known that can cover a commit after the surviving point.
    NoneKnown,
    /// A legal hold may cover such commits, or nobody could find out, and the database is declared lost all the same.
    LossAccepted,
}

/// The answer about legal holds with which a loss was declared, who gave it, and when.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossStated {
    pub holds: LossHolds,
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
    pub fork_expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drop_plan: Option<DropPlan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss_plan: Option<LossPlan>,
    /// The data node that first brought this order to Control for its caller, so that a node that misused a caller's
    /// capability can be found.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brought_by: Option<rtdb_store::register::NodeId>,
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

fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

impl RetryId {
    pub fn new(principal: &str, key: &[u8]) -> Self {
        Self { principal: hex_lower(&Sha256::digest(principal.as_bytes())), key: hex_lower(key) }
    }

    fn id(&self) -> String { format!("{}.{}", self.principal, self.key) }

    /// The hashed prefix the record and its timer share.
    pub fn prefix(&self) -> u8 {
        let [first, ..]: [u8; 32] = Sha256::digest(self.id().as_bytes()).into();
        first
    }

    pub fn record_key(&self, pool: &Pool) -> Result<String> {
        Ok(self.register_key(pool)?.into_string())
    }

    pub fn register_key(&self, pool: &Pool) -> Result<RegisterKey> {
        ControlFamily::LifecycleRetry.key(pool.as_str(), &[&self.principal, &self.key])
    }
}
