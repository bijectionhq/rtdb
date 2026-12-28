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
    pub basis: DropBasis,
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

/// The head revision that an order compares, or an unpublished birth retired by RTDB.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum DropBasis {
    Ordered { expected_version: u64 },
    Unbound,
}

impl DropRecord {
    /// The record of a drop admitted when the keepers' witnessed time was at least `fork_time_lo_micros`, promising
    /// unreadability within `legal_erasure_bound` of it. The bound is the one configured where the drop is admitted
    /// (`domainStorage.legalErasureBound`); it is stamped here, once, and the record is create-only, so a later change
    /// of the setting never moves this drop's deadline (K11).
    /// The common arming rule rounds up to whole microseconds and refuses an unrepresentable deadline.
    pub fn stamp(fork_time_lo_micros: i64, legal_erasure_bound: Duration, origin: DropOrigin, basis: DropBasis) -> Result<Self> {
        let admitted = rtdb_value::timestamp::Timestamp(fork_time_lo_micros);
        let deadline = rtdb_history::erasure_time::legal_erase_by_bound(admitted, legal_erasure_bound)
            .ok_or_else(|| Anomaly::from_code(crate::errors::DROP_DEADLINE, "The drop deadline is outside the timestamp range"))?;
        Ok(Self {
            unreadable_by_micros: deadline.0, admitted_at_micros: Some(fork_time_lo_micros),
            origin, basis, counters: DropCounters::default(),
        })
    }

}

/// The admitted caller metadata of a drop, empty for a timer drop.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropOrigin {
    #[serde(deserialize_with = "drop_caller_label")]
    pub caller_label: Vec<u8>,
    pub retry: Option<RetryId>,
    /// The additional writer binding of a scoped call.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub scope_epoch: Option<u64>,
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
