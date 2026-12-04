use logkeeper_contract::BatchSeal;
use rtdb_store::directory::{Cell, Db, registers::quarantine::{QuarantineBound, QuarantineRecord, QuarantineStatus, quarantined}};
use rtdb_log::DatabaseLog;
use rtdb_types::{Result, WRITER_QUARANTINED};

use super::MultiDatabase;

impl MultiDatabase {
    pub(super) fn require_locally_clear(&self) -> Result<()> {
        if self.quarantine.is_some() {
            return Err(quarantined(Db(self.options.database)));
        }
        Ok(())
    }

    pub(super) async fn check_quarantine(&self, log: &DatabaseLog) -> Result<()> {
        let cell = Cell::new(log.db.cell.as_str());
        let db = Db(self.options.database);
        if let Some(registers) = self.options.domain_storage.quarantine_registers() {
            if let Some(incident) = &self.quarantine {
                registers.quarantines().record(&cell, db, incident).await?;
            } else {
                registers.quarantines().require_clear(&cell, db).await?;
            }
        }
        self.require_locally_clear()
    }

    pub(super) async fn require_quarantine_clear(&self) -> Result<()> {
        if let Some(seat) = self.db_log.seat() {
            return self.check_quarantine(&seat.log).await;
        }
        self.require_locally_clear()
    }

    pub(super) async fn quarantine_writer(&mut self, held: Option<BatchSeal>, sent: BatchSeal) {
        self.seat_state.epoch = None;
        self.writes().withdraw_writer();
        self.clear_exact_mirror();
        let seat = self.db_log.seat().expect("an equivocated append has a seat").clone();
        self.quarantine.get_or_insert_with(|| {
            let bytes = |seal: BatchSeal| {
                let mut bytes = Vec::new();
                seal.put(&mut bytes);
                bytes
            };
            QuarantineRecord {
                genesis: seat.segment().genesis.bytes(), held: held.map(bytes), sent: bytes(sent),
                status: QuarantineStatus::Pending,
            }
        });
        match self.check_quarantine(&seat.log).await {
            Err(error) if error.code != WRITER_QUARANTINED => {
                tracing::error!(target: "rtdb::incident", database = %self.options.database, %error,
                    "The writer's quarantine could not be recorded");
            }
            _ => self.seat_state.seating = super::seat::Seating::HandedOff,
        }
        drop(seat.writer.withdraw().await);
        if let Some(held) = held
            && let Err(error) = self.verify_quarantine(&seat.log, &seat.segment(), held).await
        {
            tracing::warn!(target: "rtdb::incident", database = %self.options.database, %error,
                "The quarantined writer's held seal still needs verification");
        }
    }

    async fn verify_quarantine(
        &self, log: &DatabaseLog, segment: &logkeeper_contract::SegmentRef, held: BatchSeal,
    ) -> Result<()> {
        let Some(registers) = self.options.domain_storage.quarantine_registers() else { return Ok(()) };
        let cell = Cell::new(log.db.cell.as_str());
        let db = Db(self.options.database);
        let quarantines = registers.quarantines();
        let Some(current) = quarantines.observe(&cell, db).await? else { return Ok(()) };
        if self.quarantine.as_ref() != Some(&current.value) {
            return Ok(());
        }
        let verified = log.reads.recovery_bound(segment, &held).await.map_err(rtdb_log::log_error)?;
        let mut seal = Vec::new();
        verified.seal.put(&mut seal);
        let bound = QuarantineBound { through: verified.through.0, seal };
        quarantines.advance(&cell, db, &current, QuarantineStatus::Verified(bound)).await?;
        Ok(())
    }
}
