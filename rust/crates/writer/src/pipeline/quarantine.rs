#[path = "quarantine_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod quarantine_step;

use logkeeper_contract::BatchSeal;
use rtdb_log::DatabaseLog;
use rtdb_store::register::Db;
use rtdb_value::error::Result;

use super::{WriterCore, admission::Admission, seat::Health};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound;

impl WriterCore {
    pub(super) fn require_locally_clear(&self) -> Result<()> {
        Admission::require_clear(&self.seat.admission, Db(self.options.database))?;
        quarantine_step::local_result(self.seat.phase.regressed().cloned())
    }

    pub(super) async fn check_quarantine(&self, _log: &DatabaseLog) -> Result<()> {
        self.require_locally_clear()
    }

    pub(super) async fn require_quarantine_clear(&self) -> Result<()> {
        self.require_locally_clear()
    }

    /// Withdraws the writer, has the cell's [`super::EquivocationRecorder`] make the incident durable, and leaves the
    /// report on the seat for the acting cell. The caller answers the refused writes only after this returns, so an
    /// answered equivocation is recorded unless the recorder refused it; the report then says so and the cell retries.
    /// The keeper's held seal is reported only when the end the writer acknowledged before withdrawing lies at or before
    /// the sent batch's predecessor end (`bound::bounds`), the bound the cell's recovery successor relies on; withdrawn,
    /// the writer acknowledges nothing more.
    pub(super) async fn quarantine_writer(&mut self, held: Option<BatchSeal>, sent: BatchSeal) {
        let acknowledged = self.seat.phase.occupant().map(|occupant| occupant.writer.acknowledged.0);
        self.writes().withdraw_writer();
        let held = quarantine_step::reportable(held, bound::bounds(acknowledged, sent.previous_last.0));
        self.clear_exact_mirror();
        #[allow(clippy::expect_used, reason = "Only an append on a seat answers with an equivocation. Without its segment the incident has no report, so the withdrawn writer must end here.")]
        let seat = self.db_log.seat().expect("an equivocated append has a seat").clone();
        if quarantine_step::first_report(self.seat.admission.quarantined) {
            let (quarantined, recorded) = quarantine_step::new_incident();
            let bytes = |seal: BatchSeal| {
                let mut bytes = Vec::new();
                seal.put(&mut bytes);
                bytes
            };
            self.seat.equivocation.report(super::EquivocationReport {
                genesis: seat.segment().genesis.bytes(),
                held: held.map(bytes),
                sent: bytes(sent),
                recorded,
            });
            self.seat.phase.fail(Health::Unavailable);
            self.seat.admission.quarantined = quarantined;
        }
        self.seat.phase.hand_off();
        self.record_equivocation().await;
        drop(seat.writer.withdraw().await);
    }

    /// The writer already admits and acknowledges nothing, so waiting here holds back only its own replies.
    async fn record_equivocation(&self) {
        let Some((report, recorder)) = quarantine_step::recording(
            self.seat.equivocation.unrecorded(), self.options.equivocations.as_ref(),
        ) else { return };
        match recorder.record(Db(self.options.database), &report).await {
            Ok(()) => self.seat.equivocation.recorded(),
            Err(error) => tracing::error!(target: "rtdb::incident", database = %self.options.database, code = %error.code.name,
                "An equivocation is not recorded yet; the cell retries while this process lives"),
        }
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
            bytes.into_iter().flat_map(|byte| {
                let (high, low) = quarantine_step::seal_pair(byte);
                [char::from(high), char::from(low)]
            }).collect::<String>()
        };
        tracing::error!(target: "rtdb::incident", database = %self.database, code = rtdb_log::errors::WRITER_EQUIVOCATED.name,
            held = ?self.held.as_ref().map(seal), sent = %seal(&self.sent), unverified_after = self.sent.previous_last.0,
            "Possible key compromise: a keeper answered this writer's append as equivocation, a writer bug or a second process signing with the segment's key; history after position {} is unverified",
            self.sent.previous_last.0);
        rtdb_value::error::Anomaly::from_code(crate::errors::WRITER_EQUIVOCATED,
            format!("Writer equivocation incident, possible key compromise; the write outcome is unknown: {self:?}"))
    }
}
