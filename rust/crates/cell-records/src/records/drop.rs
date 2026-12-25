//! Drop evidence and its create-only storage.

use super::*;
use rtdb_value::coord::Version;

/// Maximum byte length of the opaque caller label on a database drop.
pub const MAX_DROP_CALLER_LABEL_BYTES: usize = 256;

/// Create-only drop record (`ControlFamily::DropEvidence`): written before a drop seal; its
/// existence replaces `Sealed -> Dropped` and holds the first drop's deadline and caller origin.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropRecord {
    /// By when the dropped database's data is unreadable, in microseconds: the lower bound of the
    /// keepers' witnessed time when the drop was admitted, plus the legal erasure bound.
    pub unreadable_by_micros: i64,
    /// The keepers' witnessed time when the drop was admitted, at least. `None` in a record from before this was kept. The
    /// deadline does not tell it, because the bound that was configured then is not kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admitted_at_micros: Option<i64>,
    pub origin: DropOrigin,
    pub holds: DropHolds,
    pub counters: DropCounters,
}

/// What a drop does with the owner counters that the database still owes. They are reported, and no failing receiver decides
/// over a deletion.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropCounters {
    /// Whoever ordered the drop gives up the counters that are still owed. Without this statement the drop is refused while a
    /// read shows that one is owed and the database can still be resumed to deliver it.
    pub abandoned: bool,
    /// How many counters were owed when the database ended, so that their receiver never hears of them. `None` where nobody
    /// could count them, or nobody was asked: a damaged history, a quarantine, a restore that hides the head, a head that no
    /// writer can open, and a drop that nobody ordered.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub lost: Option<u64>,
}

impl DropCounters {
    /// What an order says before anybody counted.
    pub fn ordered(abandoned: bool) -> Self { Self { abandoned, lost: None } }
}

/// What the owner of the legal holds decided before it ordered a drop. RTDB keeps no record of the holds in force, so it
/// cannot check this answer. It stores the answer with the drop, and an order without one does not decode.
/// The owner answers from its complete list of holds only. An empty list that may miss an entry is no answer, and then no
/// order may be sent: RTDB cannot tell the two apart, and it destroys data on this answer.
/// The answer must also still be true when the order arrives: no hold that covers the dropped database can be committed
/// after the read, unless no attempt of this drop order is ever sent.
/// Bijection meets this duty in `admit_drop` (887cdfb86b8): only `EveryHold::compare` forms the complete list, by comparing
/// its ledger with the Original's own index of holds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum HoldDecision {
    /// No hold stood at `position` of `database`, which records the owner's holds. For a quarantined installation that is
    /// its custody ledger, never the quarantined database. RTDB judges `position` only if `database` is the dropped one.
    /// `fence_version` is the version at which the suspension stood when the holds were read, as its receipt told it. It is
    /// `None` only for a database that nothing can suspend ([`HoldStatement::fence_told`]). An order for a quarantined one names its quarantine instead, and
    /// RTDB takes on trust that the holds were read after it.
    NoneStands {
        database: Db,
        position: u64,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        fence_version: Option<Version>,
    },
    /// The holds that still stood were released by the signed statement of this digest. `fence_version` is as in `NoneStands`.
    Released {
        statement: [u8; 32],
        #[serde(deserialize_with = "Deserialize::deserialize")]
        fence_version: Option<Version>,
    },
    /// The database belongs to no installation, so no hold can cover it.
    NoInstallation,
    /// `database`, the parent of the dropped branch, recorded the end of the branch before this order was sent. No hold stood at
    /// `position` of the parent, and none was committed between `position` and that record. A hold placed after the record does
    /// not cover the branch, so no hold can follow this order. The dropped database is the branch or the last one that continues
    /// it after a declared loss, and the end covers each of them. RTDB checks both ids against its own records and takes the
    /// rest from the owner. A branch under any other decision is settled only by the drop of its original under the same decision.
    BranchRetired { database: Db, position: u64 },
}

/// A hold decision with the database it allows to drop. Every order carries one, and RTDB refuses it for another database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldStatement {
    pub dropped: Db,
    /// The database that the owner's own records name for this decision: the original of the installation, a branch, a custody
    /// ledger. `dropped` is that one, or the last one that continues it after declared losses. The owner learns the successor
    /// from RTDB's answers, so a wrong answer could name a database of somebody else. RTDB follows the
    /// signed births of the successors back to it before it ends the head. A sender never copies this id from an answer or from
    /// the request of its caller.
    pub listed: Db,
    /// The restore over which this was decided, by the digest of its order. A committed restore that nobody can finish hides the
    /// head. It undoes commits, so a hold that was lifted above its cut stands again, and the head below it does not show
    /// that. So whoever ends the database there says that they looked at the holds as the restore leaves them. `None` where no
    /// restore hides the head. RTDB refuses the order unless it names the one that hides the head when the End is sealed
    /// ([`DropHolds::require_restore`]).
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub restore: Option<[u8; 32]>,
    pub decision: HoldDecision,
}

/// What a decision that was read from a list of holds says about the moment of the read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FenceTold {
    /// The fence of the suspension over which the holds were read.
    pub fence: Option<Version>,
    /// The version at which the holds were read, if that was in the dropped database. No other one can be compared with its fence.
    pub read: Option<Version>,
}

impl HoldStatement {
    /// The fence that this decision was taken over. `None` for a decision that read no list of holds.
    pub fn fence_told(&self) -> Option<FenceTold> {
        match self.decision {
            HoldDecision::NoneStands { database, position, fence_version } =>
                Some(FenceTold { fence: fence_version, read: (database == self.dropped).then_some(Version(position)) }),
            HoldDecision::Released { fence_version, .. } => Some(FenceTold { fence: fence_version, read: None }),
            HoldDecision::NoInstallation | HoldDecision::BranchRetired { .. } => None,
        }
    }

    /// Refuses the statement for a drop of any other database than the one it names.
    pub fn require_dropped(&self, database: Db) -> Result<()> {
        if self.dropped == database { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::DROP_STATEMENT, format!(
            "The hold decision allows the drop of {}, and the order drops {database}", self.dropped,
        )))
    }
}

/// Why no legal hold keeps the dropped database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum DropHolds {
    /// What the drop's order carried ([`DropHolds::ordered`]).
    Ordered(HoldStatement),
    /// RTDB itself ends a database that no name serves, such as an expired fork that was never attached. Nobody ordered
    /// this drop, so nobody decided about holds. No order can claim this.
    Unbound,
}

impl DropHolds {
    pub fn fence_told(&self) -> Option<FenceTold> {
        match self {
            Self::Ordered(statement) => statement.fence_told(),
            Self::Unbound => None,
        }
    }

    /// Refuses a drop of `database` unless its hold decision was taken over `hidden`, the restore that hides the head, or over
    /// none if none does. A restore that was shown or given up since the decision left other holds than the ones it looked at.
    /// A drop that nobody ordered names none.
    pub fn require_restore(&self, database: Db, hidden: Option<[u8; 32]>) -> Result<()> {
        let named = match self {
            Self::Ordered(statement) => statement.restore,
            Self::Unbound => None,
        };
        if named == hidden { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::DROP_RESTORE, match hidden {
            Some(restore) => format!(
                "A restore that nobody can finish hides the head of {database}, and the hold decision does not name it. The restore \
                 undoes commits, so a legal hold that was lifted can stand again. Decide about the holds as the restore leaves \
                 them, and name the restore {} in the decision", rtdb_reclaim_ledger::collection::hex(&restore),
            ),
            None => format!(
                "The hold decision for the drop of {database} was taken over a restore that no longer hides its head: the restore was \
                 finished or given up. Look at the legal holds again, and name no restore"
            ),
        }).with_remedy(rtdb_value::error::Remedy::HoldsOverRestore { restore: hidden }))
    }

    /// The holds of an order that drops `database`: `statement`, unless it names another database.
    pub fn ordered(statement: HoldStatement, database: Db) -> Result<Self> {
        statement.require_dropped(database)?;
        Ok(Self::Ordered(statement))
    }
}

impl DropRecord {
    /// The record of a drop admitted when the keepers' witnessed time was at least `fork_time_lo_micros`, promising
    /// unreadability within `legal_erasure_bound` of it. The bound is the one configured where the drop is admitted
    /// (`domainStorage.legalErasureBound`); it is stamped here, once, and the record is create-only, so a later change
    /// of the setting never moves this drop's deadline (K11).
    pub fn stamp(fork_time_lo_micros: i64, legal_erasure_bound: Duration, origin: DropOrigin, holds: DropHolds) -> Self {
        let bound = i64::try_from(legal_erasure_bound.as_micros()).unwrap_or(i64::MAX);
        Self {
            unreadable_by_micros: fork_time_lo_micros.saturating_add(bound), admitted_at_micros: Some(fork_time_lo_micros),
            origin, holds, counters: DropCounters::default(),
        }
    }

    /// Refuses an order that names no writer epoch. Without one nothing ties its hold decision to a writer that stopped,
    /// so a hold could follow the decision, and an original with a range that nobody can certify would wait for ever.
    pub fn require_writer(&self) -> Result<()> {
        match (&self.holds, self.origin.scope_epoch) {
            (DropHolds::Ordered(_), None | Some(0)) => Err(DropOrigin::without_writer()),
            (DropHolds::Ordered(_), Some(_)) | (DropHolds::Unbound, _) => Ok(()),
        }
    }
}

/// The admitted caller metadata of a drop, empty for a timer drop.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropOrigin {
    #[serde(deserialize_with = "drop_caller_label")]
    pub caller_label: Vec<u8>,
    pub retry: Option<RetryId>,
    /// The writer epoch that whoever ordered the drop froze before it looked at the holds. Only a drop nobody ordered has none.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub scope_epoch: Option<u64>,
}

impl DropOrigin {
    /// The refusal of an order that names no writer epoch.
    pub fn without_writer() -> Anomaly {
        Anomaly::from_code(crate::errors::DROP_WRITER,
            "A drop names the writer epoch that was suspended before the legal holds were looked at (`writer_epoch`)")
    }
}

fn drop_caller_label<'de, D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Vec<u8>, D::Error> {
    let label = Vec::<u8>::deserialize(deserializer)?;
    if label.len() > MAX_DROP_CALLER_LABEL_BYTES {
        return Err(serde::de::Error::custom("A drop caller label may contain at most 256 bytes"));
    }
    Ok(label)
}

impl ControlRecords {
    pub fn drops(&self) -> RemovableRegister<DropRecord> { self.store.removable(removable_family!(ControlFamily::DropEvidence.declaration())) }

    pub fn drop_key(&self, pool: &Pool, db: Db) -> Result<RegisterKey> {
        ControlFamily::DropEvidence.key(pool.as_str(), &[&db.to_string()])
    }

    /// `db`'s recorded drop in `pool`, read now.
    pub async fn dropped(&self, pool: &Pool, db: Db) -> Result<Option<DropRecord>> {
        Ok(self.drops().read(&self.drop_key(pool, db)?).await?.map(|record| record.value))
    }

    /// Records `record` create-only and answers the drop that stands: `record`, or an earlier drop's.
    pub async fn record_drop(&self, pool: &Pool, db: Db, record: &DropRecord) -> Result<DropRecord> {
        let key = self.drop_key(pool, db)?;
        let reg = self.drops();
        let mut prepared = reg.prepare_create(&key, record)?;
        match reg.send(&mut prepared).await? {
            SendOutcome::Applied(_) => Ok(record.clone()),
            SendOutcome::NotApplied => reg
                .read(&key)
                .await?
                .map(|recorded| recorded.value)
                .ok_or_else(|| Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "A recorded drop vanished; retry")),
            SendOutcome::Unknown => match reg.settle(&prepared).await {
                Ok(WriteSettlement::Applied(_)) => Ok(record.clone()),
                Ok(WriteSettlement::NotApplied(Some(existing))) => Ok(existing.value),
                Ok(
                    WriteSettlement::NotApplied(None)
                    | WriteSettlement::Pending(_)
                    | WriteSettlement::Unknown(_),
                )
                | Err(_) => Err(Anomaly::from_code(
                    rtdb_store::errors::OUTCOME_UNKNOWN,
                    format!("{key} drop record outcome is unsettled"),
                )),
            },
        }
    }

    /// Forgets `db`'s drop record once disposal and the retention window are complete.
    pub async fn forget_drop(&self, pool: &Pool, db: Db) -> Result<()> {
        self.drops().delete(&self.drop_key(pool, db)?).await
    }
}
