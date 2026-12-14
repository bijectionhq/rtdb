//! Lifecycle receipt identity, admission, and recorded settlement.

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
        fence_bytes: Vec<u8>,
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
    /// A declared loss: `End{Lost}` at `end_position`, continued by the born `successor`.
    ///
    /// The loss of home of a database of shards (SHARD-v2 R60 S7, H1–H5) also states the cut `C` its successor `D′` continues, the
    /// interval of the version line it undid and its cause. A loss at N = 1 states none of them, and its receipt's bytes are today's.
    Lost {
        database: Db,
        successor: Db,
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
    CensusRegisterEdited {
        database: Db,
    },
    Refused {
        code: String,
        message: String,
    },
    Extension(crate::lifecycle::extension::ExtensionPayload),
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
        let wire: &[u8; 32] = bytes.try_into().map_err(|_| {
            Anomaly::from_code(crate::errors::FORK_RETRY_TIME, "A fork retry key is 32 bytes")
        })?;
        let (issued, nonce) = wire.split_first_chunk::<8>().expect("a 32-byte key has an 8-byte prefix");
        let issued_at_millis = i64::from_be_bytes(*issued);
        if issued_at_millis < 0 {
            return Err(Anomaly::from_code(crate::errors::FORK_RETRY_TIME, "A fork retry key uses a nonnegative Unix millisecond timestamp"));
        }
        Ok(Self { issued_at_millis, nonce: nonce.try_into().expect("a 24-byte fork nonce") })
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
}

/// Unified retry key carrying `issued_at_millis` so receipts expire under one per-pool
/// `expired_through` watermark (Pass C §3.2, T37).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptKey {
    pub issued_at_millis: i64,
    pub principal: String,
    pub key: String,
}

impl ReceiptKey {
    pub fn suffix(&self) -> [String; 3] {
        [
            format!("{:020}", self.issued_at_millis.max(0)),
            self.principal.clone(),
            self.key.clone(),
        ]
    }

    /// Admission skew check (T37): rejects keys too far in the future or already below the watermark.
    pub fn check_admission(&self, now_millis: i64, max_future_skew_millis: i64, expired_through: i64) -> Result<()> {
        if self.issued_at_millis <= expired_through {
            return Err(crate::errors::receipt_expired());
        }
        if self.issued_at_millis > now_millis.saturating_add(max_future_skew_millis) {
            return Err(Anomaly::from_code(crate::errors::RECEIPT_SKEW, "Retry key issued_at exceeds allowed clock skew"));
        }
        Ok(())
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
    pub fn prefix(&self) -> u8 { Sha256::digest(self.id().as_bytes())[0] }

    pub fn record_key(&self, pool: &Pool) -> Result<String> {
        Ok(self.register_key(pool)?.into_string())
    }

    pub fn register_key(&self, pool: &Pool) -> Result<RegisterKey> {
        ControlFamily::LifecycleRetry.key(pool.as_str(), &[&self.principal, &self.key])
    }
}
