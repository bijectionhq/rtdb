//! How much evidence a database keeps below its history floor, as its writer last measured it.
//!
//! A raised floor ends the reads of the cuts it passes. The packs of those cuts stay until the horizon of every retry decided
//! there has passed, so only new writes can be held back when they grow past the limit
//! ([`super::cut_evidence::evidence_has_room`]). Erasures have a reserve of their own past it, counted in the records they
//! append there ([`super::cut_evidence::spent_past_limit`]).
//!
//! The stock grows when the floor passes packs and falls when collection deletes them. Only this writer raises the floor of an
//! awake database, so it measures after each raise, and once when it starts: an earlier writer, or a raise while the database
//! was parked, may have left evidence behind. While the stock is over the limit it measures again until collection has
//! made room.

use std::sync::{Arc, Mutex, PoisonError, atomic::{AtomicU64, Ordering}};

use logkeeper_contract::{Head, Lsn, Versioned};
use tokio_util::task::AbortOnDropHandle;

use rtdb_reclaim_ledger::seal_archive::Archive;

#[derive(Clone, Copy, Debug)]
struct Stock {
    /// The archive's floor, as the head annex records it.
    floor: Lsn,
    /// What lay below the floor at the last measure.
    bytes: u64,
    /// No raise has passed the floor of the last measure. False until the first one.
    current: bool,
}

impl Default for Stock {
    fn default() -> Self { Self { floor: Lsn(0), bytes: 0, current: false } }
}

/// The count an append authority carries on. Only the one authority with appends in flight writes it.
#[derive(Clone, Default)]
pub(super) struct ErasuresPastLimit(Arc<AtomicU64>);

impl ErasuresPastLimit {
    pub(super) fn get(&self) -> u64 { self.0.load(Ordering::Relaxed) }

    pub(super) fn set(&self, records: u64) { self.0.store(records, Ordering::Relaxed); }
}

#[derive(Default)]
pub(super) struct KeptEvidence {
    stock: Arc<Mutex<Stock>>,
    /// Erasure records appended since the stock had room. A new writer starts at zero.
    erasures_past_limit: ErasuresPastLimit,
    measuring: Option<AbortOnDropHandle<()>>,
}

impl KeptEvidence {
    fn stock(&self) -> Stock { *self.stock.lock().unwrap_or_else(PoisonError::into_inner) }

    /// Takes the archive floor that `head` carries after a raise.
    pub(super) fn floor_raised(&self, head: &Versioned<Head>) {
        let Ok(Some(floor)) = rtdb_log::restorable_floor::RestorableFloor::recorded_lsn(head) else { return };
        let mut stock = self.stock.lock().unwrap_or_else(PoisonError::into_inner);
        if floor > stock.floor { (stock.floor, stock.current) = (floor, false); }
    }

    pub(super) fn bytes(&self) -> u64 { self.stock().bytes }

    pub(super) fn erasures_past_limit(&self) -> &ErasuresPastLimit { &self.erasures_past_limit }

    #[cfg(test)]
    pub(super) fn measured(&self, bytes: u64) { self.stock.lock().unwrap().bytes = bytes; }
}

impl super::WriterCore {
    /// Whether the evidence kept below the floor leaves room for every client write.
    pub(super) fn evidence_has_room(&self) -> bool {
        super::cut_evidence::evidence_has_room(self.kept_evidence.bytes(), self.db_log.quota_bytes())
    }

    /// Whether the stock needs a measure: this writer has none, the floor moved, or the limit holds writes back and collection
    /// may have made room.
    pub(super) fn evidence_unmeasured(&self) -> bool {
        self.db_log.quota_bytes().is_some() && (!self.kept_evidence.stock().current || !self.evidence_has_room())
    }

    /// Measures the stock beside the writer. A failed read leaves the last measure in force and is tried again.
    pub(super) fn measure_evidence(&mut self) {
        if self.kept_evidence.measuring.as_ref().is_some_and(|task| !task.is_finished()) { return; }
        let Some(log) = self.db_log.seat().map(|seat| seat.log.clone()) else { return };
        let (store, domain) = (Arc::clone(&self.store), self.options.domain.clone());
        let (database, replication) = (self.options.database, self.db_log.replication());
        let stock = Arc::clone(&self.kept_evidence.stock);
        self.kept_evidence.measuring = Some(AbortOnDropHandle::new(tokio::spawn(async move {
            let measure = async {
                let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
                let recorded = rtdb_log::restorable_floor::RestorableFloor::recorded_lsn(&observed.head).map_err(rtdb_log::log_error)?;
                let floor = recorded.unwrap_or(Lsn(0)).max(stock.lock().unwrap_or_else(PoisonError::into_inner).floor);
                let bytes = Archive::new(store.as_ref(), &domain, database, replication).bytes_below(floor).await?;
                Ok::<_, rtdb_value::error::Anomaly>((floor, bytes))
            };
            match measure.await {
                Ok((floor, bytes)) => {
                    let mut stock = stock.lock().unwrap_or_else(PoisonError::into_inner);
                    stock.bytes = bytes;
                    // A raise during the read asks for another measure.
                    if stock.floor <= floor { (stock.floor, stock.current) = (floor, true); }
                    tracing::debug!(target: "rtdb::writer::commit", %database, kept_evidence_bytes = bytes, "Measured the kept evidence");
                }
                Err(error) => tracing::warn!(%database, code = %error.code.name, "The kept evidence was not measured; the writer retries"),
            }
        })));
    }
}
