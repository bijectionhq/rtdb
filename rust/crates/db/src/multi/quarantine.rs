use logkeeper_contract::BatchSeal;
use rtdb_directory::{Cell, Db, registers::quarantine::{QuarantineRecord, quarantined}};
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
            QuarantineRecord { genesis: seat.segment().genesis.bytes(), held: held.map(bytes), sent: bytes(sent) }
        });
        if let Err(error) = self.check_quarantine(&seat.log).await
            && error.code != WRITER_QUARANTINED
        {
            tracing::error!(target: "rtdb::incident", database = %self.options.database, %error,
                "The writer's quarantine could not be recorded");
        }
        drop(seat.writer.withdraw().await);
    }
}
