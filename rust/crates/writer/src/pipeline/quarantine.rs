use logkeeper_contract::BatchSeal;
use rtdb_log::DatabaseLog;
use rtdb_store::register::Db;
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

/// An append a keeper answered as equivocation: the writer's seal and one it holds of the same key cannot lie on one
/// history, so a writer bug or a second process signing with the segment's key signed one of them, which signals key
/// compromise. Paged, counted in `rtdb_writer_equivocated_total`, and never retried: the writer is withdrawn. The write's
/// outcome is unknown and the database enters quarantine pending operator review.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WriterEquivocation {
    pub(crate) database: uuid::Uuid,
    /// The keeper's seal, where it verified under the segment's key.
    pub(crate) held: Option<logkeeper_contract::BatchSeal>,
    pub(crate) sent: logkeeper_contract::BatchSeal,
}

impl WriterEquivocation {
    /// Counts the incident in `incidents`, logs it with both seals, and answers the anomaly the write fails with.
    pub(crate) fn raise(&self, incidents: &dyn rtdb_observe::IncidentSink) -> rtdb_value::error::Anomaly {
        incidents.record(rtdb_observe::Incident::new(
            crate::incidents::WRITER_EQUIVOCATED_TOTAL,
            rtdb_log::errors::WRITER_EQUIVOCATED.name,
            format!("A keeper answered the append as equivocation: {self:?}"),
        ).with_database(self.database.to_string()));
        let seal = |seal: &logkeeper_contract::BatchSeal| {
            let mut bytes = Vec::new();
            seal.put(&mut bytes);
            bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>()
        };
        tracing::error!(target: "rtdb::incident", database = %self.database, code = rtdb_log::errors::WRITER_EQUIVOCATED.name,
            held = ?self.held.as_ref().map(seal), sent = %seal(&self.sent), unverified_after = self.sent.previous_last.0,
            "Possible key compromise: a keeper answered this writer's append as equivocation, a writer bug or a second process signing with the segment's key; history after position {} is unverified",
            self.sent.previous_last.0);
        rtdb_value::error::Anomaly::from_code(crate::errors::WRITER_EQUIVOCATED,
            format!("Writer equivocation incident, possible key compromise; the write outcome is unknown: {self:?}"))
    }
}
