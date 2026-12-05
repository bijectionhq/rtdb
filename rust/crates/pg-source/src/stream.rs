use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::error::{Anomaly, Result};
use crate::{decoder::DecodedTransaction, Decoder, Lsn, Remote, SourceConfig, config::{identifier, literal, replication_literal}, decoder::PG_EPOCH_MICROS, token::UpstreamAcknowledgement, vector_types::VectorTypes, wire::{Connection, Input, protocol, server_error}};

pub(crate) struct ChangeStream { connection: Connection, decoder: Decoder, received: Lsn }
pub(crate) struct StreamUpdate { pub received: Lsn, pub transaction: Option<DecodedTransaction>, pub reply_requested: bool }
impl ChangeStream {
    pub async fn open(remote: &Remote, config: &SourceConfig, start: Lsn, memory: Arc<MemoryBudget>) -> Result<Self> {
        let mut connection = Connection::open(remote, true, Arc::clone(&memory)).await?;
        connection.query("SET IntervalStyle = 'iso_8601'").await?;
        let vectors = VectorTypes::load(&mut connection, &memory).await?;
        connection.start_copy(&format!("START_REPLICATION SLOT {} LOGICAL {start} (proto_version '1', publication_names {})", identifier(&config.slot_name)?, replication_literal(&config.publication_name)?)).await?;
        let mut slot_check = Connection::open(remote, false, Arc::clone(&memory)).await?;
        let slot = slot_check.query(&format!(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = {}",
            literal(&config.slot_name)?,
        )).await?;
        let confirmed = slot.rows.first().ok_or_else(|| protocol("The open logical replication slot is absent"))?
            .cell(0)?.ok_or_else(|| protocol("The open logical replication slot has no confirmed position"))?.parse()?;
        require_replayable_slot(start, confirmed)?;
        Ok(Self { connection, decoder: Decoder::new(config.ignore_tables.clone(), memory).with_vector_types(vectors), received: start })
    }
    pub async fn read(&mut self) -> Result<StreamUpdate> {
        loop {
            let frame = self.connection.read().await?;
            match frame.tag {
                b'd' => {
                    let mut input = Input::new(&frame.bytes);
                    return match input.u8()? {
                        b'w' => {
                            let start = Lsn(input.u64()?); input.u64()?; input.i64()?; self.received = self.received.max(start);
                            let transaction = self.decoder.receive_decoded(input.rest())?;
                            if let Some(transaction) = &transaction {
                                self.received = self.received.max(transaction.lsn);
                            }
                            Ok(StreamUpdate { received: self.received, transaction, reply_requested: false })
                        }
                        b'k' => { self.received = self.received.max(Lsn(input.u64()?)); input.i64()?; let reply_requested = input.u8()? != 0; input.end()?; Ok(StreamUpdate { received: self.received, transaction: None, reply_requested }) }
                        _ => Err(protocol("Unknown replication CopyData message")),
                    };
                }
                b'N' | b'S' => {},
                b'E' => return Err(server_error(&frame.bytes)?),
                b'c' | b'C' | b'Z' => return Err(crate::wire::network("PostgreSQL ended the logical replication stream")),
                _ => return Err(protocol("Unexpected backend message during logical replication")),
            }
        }
    }
    pub(crate) async fn acknowledge(&mut self, permit: &UpstreamAcknowledgement) -> Result<()> {
        let time = chrono::Utc::now().timestamp_micros().checked_sub(PG_EPOCH_MICROS).ok_or_else(|| protocol("Standby status timestamp overflow"))?;
        self.connection.send(b'd', &standby_status(permit, time)).await
    }
}

fn standby_status(permit: &UpstreamAcknowledgement, time: i64) -> [u8; 34] {
    let mut bytes = [0; 34];
    bytes[0] = b'r';
    for field in bytes[1..25].chunks_exact_mut(8) {
        field.copy_from_slice(&permit.through().0.to_be_bytes());
    }
    bytes[25..33].copy_from_slice(&time.to_be_bytes());
    bytes
}

fn require_replayable_slot(requested: Lsn, confirmed: Lsn) -> Result<()> {
    if confirmed > requested {
        return Err(Anomaly::fault(
            "xtdb.postgres/slot-ahead",
            "The PostgreSQL slot has already confirmed WAL past the recoverable intake position",
        )
        .with_context("slot-confirmed-lsn", confirmed.to_string().into())
        .with_context("requested-lsn", requested.to_string().into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resume_refuses_a_slot_that_has_confirmed_past_its_requested_position() {
        assert!(require_replayable_slot(Lsn(100), Lsn(90)).is_ok());
        assert!(require_replayable_slot(Lsn(100), Lsn(100)).is_ok());
        let refused = require_replayable_slot(Lsn(100), Lsn(101)).unwrap_err();
        assert_eq!(refused.code, "xtdb.postgres/slot-ahead");
        assert_eq!(refused.context["requested-lsn"].as_str(), Some("0/64"));
        assert_eq!(refused.context["slot-confirmed-lsn"].as_str(), Some("0/65"));
    }

    #[test]
    fn write_feedback_reports_only_the_durable_submitted_extent() {
        use crate::ConfirmationState;

        fn assert_feedback(state: &ConfirmationState, expected: u64) {
            let bytes = standby_status(&state.acknowledgement(), 1);
            let mut fields = Input::new(&bytes);
            assert_eq!(fields.u8().unwrap(), b'r');
            for _ in 0..3 {
                assert_eq!(fields.u64().unwrap(), expected);
            }
            assert_eq!(fields.i64().unwrap(), 1);
            assert_eq!(fields.u8().unwrap(), 0);
            fields.end().unwrap();
        }

        let mut state = ConfirmationState::new(Lsn(80), Some(Lsn(70)));
        state.received_through(Lsn(1000));
        state.submitted(Lsn(90));
        assert_feedback(&state, 70);
        state.adopted(Some(Lsn(85)));
        assert_feedback(&state, 85);
        state.adopted(Some(Lsn(95)));
        assert_feedback(&state, 90);
    }
}

pub(crate) struct OffsetWatch {
    connection: Connection,
    slot: String,
    publication: String,
    ingest_slot: String,
    confirmed: Lsn,
}

impl OffsetWatch {
    pub(crate) async fn open(remote: &Remote, slot: &str, config: &SourceConfig, memory: Arc<MemoryBudget>) -> Result<Self> {
        let mut connection = Connection::open(remote, false, memory).await?;
        let slot = literal(slot)?;
        let existing = connection.query(&format!(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = {slot}"
        )).await?;
        let confirmed = if let Some(row) = existing.rows.first() {
            row.cell(0)?.ok_or_else(|| protocol("The pool source slot has no confirmed LSN"))?.parse()?
        } else {
            let made = connection.query(&format!("SELECT lsn::text FROM pg_create_logical_replication_slot({slot}, 'pgoutput')")).await?;
            made.rows.first().ok_or_else(|| protocol("PostgreSQL did not create the pool source slot"))?
                .cell(0)?.ok_or_else(|| protocol("PostgreSQL did not return the initial slot LSN"))?.parse()?
        };
        Ok(Self { connection, slot, publication: literal(&config.publication_name)?,
            ingest_slot: literal(&config.slot_name)?, confirmed })
    }

    async fn peek(&mut self, slot: &str) -> Result<Option<Lsn>> {
        let result = self.connection.query(&format!(
            "SELECT lsn::text FROM pg_logical_slot_peek_binary_changes({}, NULL, 64, 'proto_version', '1', 'publication_names', {}) WHERE get_byte(data, 0) = 67 ORDER BY lsn DESC LIMIT 1",
            slot, self.publication,
        )).await?;
        result.rows.first().map(|row| row.cell(0)?.ok_or_else(|| protocol("The source slot returned no commit LSN"))?.parse()).transpose()
    }
}

#[async_trait::async_trait]
impl rtdb_tx::external_source::SourceWatch for OffsetWatch {
    async fn sample(&mut self, observed: u64) -> Result<u64> {
        if let Some(lsn) = self.peek(&self.slot.clone()).await? { return Ok(lsn.0.max(observed)); }
        if observed == 0 {
            let slot = self.ingest_slot.clone();
            let slot_ready = self.connection.query(&format!(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name = {slot} AND NOT active"
            )).await?;
            if !slot_ready.rows.is_empty() && let Some(lsn) = self.peek(&slot).await? { return Ok(lsn.0); }
        }
        Ok(observed)
    }

    async fn acknowledge(&mut self, observed: u64) -> Result<()> {
        let through = Lsn(observed);
        if through > self.confirmed {
            let result = self.connection.query(&format!(
                "SELECT end_lsn::text FROM pg_replication_slot_advance({}, '{}')", self.slot, through,
            )).await?;
            self.confirmed = result.rows.first().ok_or_else(|| protocol("PostgreSQL did not advance the pool source slot"))?
                .cell(0)?.ok_or_else(|| protocol("PostgreSQL did not return the advanced slot LSN"))?.parse()?;
        }
        Ok(())
    }
}
