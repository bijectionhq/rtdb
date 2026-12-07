use logkeeper_contract::BatchSeal;
use rtdb_log::DatabaseLog;
use rtdb_store::directory::Db;
use rtdb_value::error::Result;

use super::{WriterCore, admission::Admission, seat::Health};

impl WriterCore {
    pub(super) fn require_locally_clear(&self) -> Result<()> {
        Admission::require_clear(&self.seat.admission, Db(self.options.database))?;
        match &self.seat.health {
            Health::Regressed { error, .. } => Err(error.clone()),
            Health::Unloaded | Health::Ready(_) | Health::Unavailable(_) => Ok(()),
        }
    }

    pub(super) async fn check_quarantine(&self, _log: &DatabaseLog) -> Result<()> {
        self.require_locally_clear()
    }

    pub(super) async fn require_quarantine_clear(&self) -> Result<()> {
        self.require_locally_clear()
    }

    /// Withdraws the writer and records equivocation evidence on the seat so the acting cell
    /// persists quarantine without the writer reading or writing control registers (Pass C §3.4).
    pub(super) async fn quarantine_writer(&mut self, held: Option<BatchSeal>, sent: BatchSeal) {
        self.seat.epoch = None;
        self.writes().withdraw_writer();
        self.clear_exact_mirror();
        let seat = self.db_log.seat().expect("an equivocated append has a seat").clone();
        if !self.seat.admission.quarantined {
            let bytes = |seal: BatchSeal| {
                let mut bytes = Vec::new();
                seal.put(&mut bytes);
                bytes
            };
            self.seat.equivocation = Some(super::EquivocationReport {
                genesis: seat.segment().genesis.bytes(),
                held: held.map(bytes),
                sent: bytes(sent),
            });
            let prefix = self.seat.health.take_ready();
            self.seat.health = Health::Unavailable(prefix);
            self.seat.admission.quarantined = true;
        }
        self.seat.mark_handed_off();
        drop(seat.writer.withdraw().await);
    }
}
