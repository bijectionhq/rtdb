//! Drop evidence and its create-only storage.

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drop_step;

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

/// Stored control records use the same authority as native and wire clients, with the register's database id.
pub type HoldDecision = rtdb_history::disposal::Authority<Db>;
pub type HoldStatement = rtdb_history::disposal::Statement<Db>;
pub use rtdb_history::disposal::FenceTold;

/// Why no legal hold keeps the dropped database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum DropHolds {
    /// What the drop's order carried ([`DropHolds::ordered`]).
    Ordered(HoldStatement),
    /// The order that dropped `root` decided about its whole fork tree ([`DropOrigin::cascade_forks`]), and RTDB ends this
    /// descendant for it. `statement` is the one that the drop of `root` carried. Nobody suspended the descendant and nobody
    /// ordered its own drop.
    Family { root: Db, statement: HoldStatement },
    /// RTDB itself ends a database that no name serves, such as an expired fork that was never attached. Nobody ordered
    /// this drop, so nobody decided about holds. No order can claim this.
    Unbound,
}

impl DropHolds {
    pub fn fence_told(&self) -> Option<FenceTold> {
        match self {
            Self::Ordered(statement) => statement.fence_told(),
            Self::Family { .. } | Self::Unbound => None,
        }
    }

    /// Refuses a drop of `database` unless its hold decision was taken over `hidden`, the restore that hides the head, or over
    /// none if none does. A restore that was shown or given up since the decision left other holds than the ones it looked at.
    /// A drop that nobody ordered names none. The end of a family covers a descendant whatever restore hides its head.
    pub fn require_restore(&self, database: Db, hidden: Option<[u8; 32]>) -> Result<()> {
        let named = match self {
            Self::Ordered(statement) => statement.restore,
            Self::Family { .. } => return Ok(()),
            Self::Unbound => None,
        };
        let Err(current) = drop_step::check_restore(named, hidden) else { return Ok(()) };
        Err(Anomaly::from_code(crate::errors::DROP_RESTORE, match current {
            Some(restore) => format!(
                "A restore that nobody can finish hides the head of {database}, and the hold decision does not name it. The restore \
                 undoes commits, so a legal hold that was lifted can stand again. Decide about the holds as the restore leaves \
                 them, and name the restore {} in the decision", rtdb_reclaim_ledger::collection::hex(&restore),
            ),
            None => format!(
                "The hold decision for the drop of {database} was taken over a restore that no longer hides its head: the restore was \
                 finished or given up. Look at the legal holds again, and name no restore"
            ),
        }).with_remedy(rtdb_value::error::Remedy::HoldsOverRestore { restore: current }))
    }

    /// The holds of an order that drops `database`: `statement`, unless it names another database.
    pub fn ordered(statement: HoldStatement, database: Db) -> Result<Self> {
        statement.require_dropped(database)?;
        Ok(Self::Ordered(statement))
    }
}

impl DropRecord {
    /// The record under which RTDB ends a descendant of `root`, if this drop of `root` decided about its fork tree. The
    /// descendant is unreadable by the same time as `root`, and gives up the owner counters that it owes.
    pub fn of_descendant(&self, root: Db) -> Option<Self> {
        let DropHolds::Ordered(statement) = self.holds else { return None };
        self.origin.cascade_forks.then(|| Self {
            origin: DropOrigin { caller_label: self.origin.caller_label.clone(), ..DropOrigin::default() },
            holds: DropHolds::Family { root, statement },
            counters: DropCounters::ordered(true),
            ..self.clone()
        })
    }

    /// The record of a drop admitted when the keepers' witnessed time was at least `fork_time_lo_micros`, promising
    /// unreadability within `legal_erasure_bound` of it. The bound is the one configured where the drop is admitted
    /// (`domainStorage.legalErasureBound`); it is stamped here, once, and the record is create-only, so a later change
    /// of the setting never moves this drop's deadline (K11).
    /// The common arming rule rounds up to whole microseconds and refuses an unrepresentable deadline.
    pub fn stamp(fork_time_lo_micros: i64, legal_erasure_bound: Duration, origin: DropOrigin, holds: DropHolds) -> Result<Self> {
        let admitted = rtdb_value::timestamp::Timestamp(fork_time_lo_micros);
        let deadline = rtdb_history::erasure_time::legal_erase_by_bound(admitted, legal_erasure_bound)
            .ok_or_else(|| Anomaly::from_code(crate::errors::DROP_DEADLINE, "The drop deadline is outside the timestamp range"))?;
        Ok(Self {
            unreadable_by_micros: deadline.0, admitted_at_micros: Some(fork_time_lo_micros),
            origin, holds, counters: DropCounters::default(),
        })
    }

    /// Refuses an order that names no writer epoch. Without one nothing ties its hold decision to a writer that stopped,
    /// so a hold could follow the decision, and an original with a range that nobody can certify would wait for ever.
    pub fn require_writer(&self) -> Result<()> {
        let ordered = matches!(self.holds, DropHolds::Ordered(_));
        if super::life_step::names_its_writer(ordered, self.origin.scope_epoch) { Ok(()) } else { Err(DropOrigin::without_writer()) }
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
    /// Whether the order also ends every database that descends from the dropped one. The record is create-only and the End
    /// selects it, so one write decides about the whole tree.
    pub cascade_forks: bool,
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
    if !drop_step::label_fits(label.len(), MAX_DROP_CALLER_LABEL_BYTES) {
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
        use create_row_run::Unfinished;
        let key = self.drop_key(pool, db)?;
        match create_row(&self.drops(), &key, record).await {
            Ok(Created::Mine(_)) => Ok(record.clone()),
            Ok(Created::Theirs(existing)) => Ok(existing.value),
            Err(Unfinished::Vanished) => Err(Anomaly::from_code(
                rtdb_store::errors::OUTCOME_UNKNOWN, "A recorded drop vanished; retry",
            )),
            Err(Unfinished::Unsettled) => Err(Anomaly::from_code(
                rtdb_store::errors::OUTCOME_UNKNOWN, format!("{key} drop record outcome is unsettled"),
            )),
            Err(Unfinished::Mismatch) => Err(mismatched_row()),
            Err(Unfinished::Failed(error)) => Err(error),
        }
    }

    /// Forgets `db`'s drop record once disposal and the retention window are complete.
    pub async fn forget_drop(&self, pool: &Pool, db: Db) -> Result<()> {
        self.drops().delete(&self.drop_key(pool, db)?).await
    }
}
