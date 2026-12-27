//! Accepting a quarantined database's bounded history on the node that holds it (Pass C §3.4, T40): the held
//! batch's bound is verified against the keepers' recovery, and its exact successor is installed by a direct roll
//! that continues the held batch, before the quarantine clears.

use logkeeper_contract::{BatchSeal, Head, Lsn, Refusal, SegmentGenesis, SegmentRef, Versioned, WriteError};
use rtdb_log::{log_error, no_head, write_error};
use rtdb_cell_registers::standing::quarantined;
use rtdb_store::register::Db;
use rtdb_value::counter::follows;
use rtdb_value::error::{Anomaly, Result};

use super::Seats;
use crate::decide::{self, Place};
use crate::lifecycle::{OwnWrite, incident::continues_held, quarantine_bound::reaches_acknowledged};
use rtdb_cell_registers::records::QuarantineEvidenceRecord;

#[path = "quarantine_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod quarantine_step;
use quarantine_step::Installation;

impl Seats {
    /// The position through which the keepers' recovered seal reseals the held batch `seal` of `db`'s
    /// quarantined segment: the held batch's own last position, or the evidence is refused. A head that already
    /// continues the held batch carries the keepers' certificate of that end, and its keepers may have dropped the
    /// segment since, so they are not asked again.
    pub async fn verify_quarantine_bound(&self, db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<u64> {
        let (segment, held) = self.quarantined(db, evidence, seal)?;
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        let continues = continues_held(&observed.head.value, &segment.genesis, &held, self.own.verifier.as_ref());
        if let Some(position) = quarantine_step::certified_bound(held.last.0, continues) {
            return Ok(position);
        }
        let verified = self.own.segments().recovery_bound(&segment, &held).await.map_err(log_error)?;
        quarantine_step::recovered_bound(verified.last.0, verified == held).ok_or_else(corrupt)
    }

    /// Installs the exact successor of the held batch `seal` of `db`'s quarantined segment, at the verified head revision.
    /// A head still naming the quarantined segment is fenced, the fence must admit the bound,
    /// and the head is sealed onward by a direct roll. A head already sealed onward, by an earlier attempt, by the
    /// writer that replaced the reporting one or by a park, is accepted only if its own certificate continues the held
    /// batch. The installed successor's capability is dropped: the database still has no writer, and the wake after the
    /// quarantine clears seals it onward.
    pub async fn install_quarantine_successor(
        &self,
        db: Db,
        evidence: &QuarantineEvidenceRecord,
        seal: &[u8],
        expected_version: u64,
    ) -> Result<u64> {
        let (segment, held) = self.quarantined(db, evidence, seal)?;
        let through = held.last;
        let head = self.observe(db).await?.ok_or_else(no_head)?.into_head();
        let ended = matches!(decide::place(&head, self.me, &self.pool)?, Place::Ended { .. });
        let on_segment = head.value.segment().as_ref() == Some(&segment);
        let installed = match quarantine_step::installation(head.version.0, expected_version, ended, on_segment) {
            Installation::Moved => return Err(log_error(Refusal::HeadMoved { current: Box::new(head) })),
            Installation::Ended => return Err(super::ended(db)),
            Installation::Recover => self.roll_quarantined(db, &head, held).await?,
            Installation::CheckExisting => head,
        };
        if !continues_held(&installed.value, &segment.genesis, &held, self.own.verifier.as_ref()) {
            return Err(outside_bound(db, through));
        }
        // The recovery takes the annex over unread, so a deadline reservation of the quarantined segment can still stand.
        let settled = self.log(db).settle_inherited_reservation(installed).await.map_err(write_error)?;
        Ok(settled.version.0)
    }

    async fn roll_quarantined(&self, db: Db, head: &Versioned<Head>, held: BatchSeal) -> Result<Versioned<Head>> {
        let log = self.log(db);
        log.keep_open_votes(&head.value).await;
        let sealed = log.recover_hot_at(head.version, held).ours().await.map_err(|error| match error {
            WriteError::Definite(Refusal::InvalidFence) => outside_bound(db, held.last),
            other => write_error(other),
        })?;
        if !follows(sealed.head().version.0, head.version.0) {
            return Err(outside_bound(db, held.last));
        }
        Ok(sealed.head().clone())
    }

    /// The quarantined segment and its held batch `seal`, which must be the one `evidence` records for `db` and
    /// must end at or after everything the withdrawn writer may have acknowledged (`reaches_acknowledged`, over the
    /// predecessor end of the sent batch, which bounds those acknowledgements whenever the writer reported a held seal).
    fn quarantined(&self, db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<(SegmentRef, BatchSeal)> {
        if !quarantine_step::names_database(evidence.database.0.as_u128(), db.0.as_u128()) {
            return Err(corrupt());
        }
        if !quarantine_step::recorded_seal(evidence.held.as_deref(), seal) {
            return Err(quarantined(db));
        }
        let segment = SegmentRef::new(SegmentGenesis::decode(&evidence.genesis).ok_or_else(corrupt)?);
        let held = BatchSeal::decode(seal).ok_or_else(corrupt)?;
        let same_log = *segment.log_ref() == self.log(db).log_ref();
        let segment = quarantine_step::matching_segment(segment, same_log).ok_or_else(corrupt)?;
        let sent = BatchSeal::decode(&evidence.sent).ok_or_else(corrupt)?;
        let through = held.last;
        let reaches = reaches_acknowledged(through.0, sent.previous_last.0);
        quarantine_step::bounded_batch(segment, held, reaches).ok_or_else(|| outside_bound(db, through))
    }
}

fn corrupt() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::QUARANTINE_EVIDENCE, "The quarantine evidence is malformed")
}

fn outside_bound(db: Db, through: Lsn) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::QUARANTINE_OUTSIDE_BOUND, format!("Logkeeper cannot install an exact successor of {db} at the verified bound {}", through.0))
    .with_context("through", through.0.into())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_cell_due::due_store::DueStore;
    use rtdb_log::database_scope::HistoryRead;
    use rtdb_store::register::{Cell, NodeId, Pool};
    use rtdb_tx::transact::{Effects, GuardedWrite, Row, RowEffect, Window};
    use rtdb_value::{id::{EntityId, TableRef}, value::Value};
    use uuid::Uuid;

    use super::*;
    use super::super::{SeatsParts, movement::tests::TestDatabases};
    use crate::{residency::Residency, test_support::hosted_cell::HostedCell};

    /// The writer that replaced the reporting one, or the reporting one itself, parked at the held batch. The Sealed head
    /// carries the certificate of that end, so Clear accepts it as it stands, and no other batch.
    #[tokio::test]
    async fn a_clear_accepts_a_cold_head_that_ends_at_the_held_batch_and_no_other() {
        let cell = HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(10))).with_scoped_heads();
        let db = Db(Uuid::from_u128(0x70a));
        cell.create(db.0).await;
        let writer = cell.writer(db.0, 1).await;
        writer.transact(GuardedWrite {
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(),
            require: vec![], window: Window::default(), requires: vec![], guards: vec![],
            then: Effects::rows(vec![RowEffect::Put {
                table: TableRef::new("public", "docs"),
                rows: vec![Row {
                    id: EntityId::Integer(1), valid: None,
                    cells: [("note".into(), rtdb_tx::transact::Cell::Value(Value::Utf8("held".into())))].into(),
                }],
                if_absent: false,
            }]),
            otherwise: Effects::default(), adapter: None, request_digest: None, request_memory: None,
            client_admission_tag: None, write_admission: None, anchor: Default::default(),
        }.into()).await.unwrap();
        let cold = writer.park_cold().await.unwrap();
        writer.seal_parked(cold).await.unwrap();
        drop(writer);
        let log = cell.logs().observer(db.0);
        let before = log.observe_head().await.unwrap().into_head();
        assert!(matches!(&before.value, Head::Sealed { .. }));
        let HistoryRead::Held((genesis, held)) = log.seal_holding(before.value.recorded()).await.unwrap()
            else { panic!("the keepers still hold the parked segment") };
        let bytes = |batch: &BatchSeal| { let mut bytes = Vec::new(); batch.put(&mut bytes); bytes };
        let evidence = |batch: &BatchSeal| QuarantineEvidenceRecord {
            database: db, genesis: genesis.bytes(), held: Some(bytes(batch)), sent: bytes(&held),
        };
        let seats = Seats::new(SeatsParts {
            cell: Cell::new("cell"), pool: Pool::new("pool"), node: NodeId::new("node-2"), me: [2; 32],
            own: cell.logs().observer_pool(), databases: Arc::new(TestDatabases::of(&cell)),
            registers: DueStore::in_memory(), residency: Arc::new(Residency::new(8, 4)),
        });

        let accepted = evidence(&held);
        assert_eq!(seats.verify_quarantine_bound(db, &accepted, &bytes(&held)).await.unwrap(), held.last.0);
        let version = before.version.0;
        assert_eq!(seats.install_quarantine_successor(db, &accepted, &bytes(&held), version).await.unwrap(), version);
        assert!(seats.install_quarantine_successor(db, &accepted, &bytes(&held), version - 1).await.is_err());

        let rival = BatchSeal { chain: [9; 32], ..held };
        let refused = seats.install_quarantine_successor(db, &evidence(&rival), &bytes(&rival), version).await.unwrap_err();
        assert_eq!(refused.code, rtdb_cell_registers::errors::QUARANTINE_OUTSIDE_BOUND);
        assert_eq!(log.observe_head().await.unwrap().head, before, "a Clear over a Cold head seals nothing before it clears");
    }
}
