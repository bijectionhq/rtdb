//! A loss belongs to the cell's standing and the backend's authenticated cut.
use super::*;
use rtdb_cell_registers::{records::{LossIntent, StandingRecord}, standing::TerminalDecision};
use rtdb_log::{MutationError, State, StorageRefusal};
use rtdb_store::register::Tagged;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod loss_step;

fn mismatched(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::LOSS_DURABLE, format!("The successor does not continue the installed root of {db}"))
}

impl Seats {
    pub(in crate::lifecycle) async fn admit_loss(
        &self, db: Db, version: u64, successor: Db, evidence: &decide::LossEvidence,
    ) -> Result<()> {
        decide::check_loss_evidence(evidence)?;
        let current = self.records.read_standing(&self.cell, db).await?.ok_or_else(no_head)?;
        if !loss_step::holds_version(current.value.revision(), version) || current.value.standing()?.is_ended() {
            return Err(head_moved(db, "the standing changed before loss admission"));
        }
        if db == successor || current.value.loss().is_some_and(|intent| intent.successor != successor) {
            return Err(mismatched(db));
        }
        Ok(())
    }

    pub(in crate::lifecycle) async fn declare_lost(
        &self, db: Db, version: u64, order: Box<crate::lifecycle::acts::LossOrder>,
    ) -> Result<SealOutcome> {
        let successor = order.successor;
        self.admit_loss(db, version, successor, &order.evidence).await?;
        if self.loss_predecessor(successor).await? != Some(db) { return Err(mismatched(db)); }
        let through = self.surviving_cut(successor).await?.ok_or_else(|| mismatched(db))?.position;
        let bytes = serde_json::to_vec(&order).map_err(|_| mismatched(db))?;
        let prior = self.records.read_standing(&self.cell, db).await?.ok_or_else(no_head)?;
        if !loss_step::holds_version(prior.value.revision(), version) { return Err(head_moved(db, "the loss admission expired")); }
        if prior.value.loss().is_none() { self.reserve_order(db, &prior, successor, through, &bytes).await?; }
        let pending = self.records.read_standing(&self.cell, db).await?.ok_or_else(no_head)?;
        let intent = pending.value.loss().filter(|intent| loss_step::is_reserved(
            intent.successor == successor, intent.order == bytes, intent.through, through, pending.value.revision(), version,
        )).ok_or_else(|| mismatched(db))?;
        self.end_lost_log(db, through).await?;
        let decision = TerminalDecision::Lost { successor: successor.0, end_position: through };
        let event = StandingEvent::End(decision);
        if let CasOutcome::Conflict = self.records.change_standing(&self.cell, &pending, event).await? {
            return Err(crate::lifecycle::pool_heads::seal_unsettled(db));
        }
        self.release(db).await;
        self.arm_lost_collection(db).await?;
        let version = version.checked_add(1).ok_or_else(|| crate::lifecycle::pool_heads::seal_unsettled(db))?;
        Ok(SealOutcome::Sealed { version, lsn: through, writer_epoch: intent.writer_epoch })
    }

    /// Reserves the order over the open log of `db`, whose installed root has to end at the cut that `successor` continues.
    async fn reserve_order(
        &self, db: Db, prior: &Tagged<StandingRecord>, successor: Db, through: u64, order: &[u8],
    ) -> Result<()> {
        let log = self.own.log.as_ref();
        let id = DatabaseId::from(db.0);
        let Some(State::Writing(generation)) = log.state(id).await.map_err(StorageRefusal::anomaly)? else {
            return Err(decide::not_lost(&db.to_string(), db));
        };
        let root = log.durable_root(id).await.map_err(StorageRefusal::anomaly)?.ok_or_else(|| mismatched(db))?;
        if !loss_step::ends_at_cut(root.cursor().database() == id, root.cursor().through().0, through) { return Err(mismatched(db)); }
        let intent = LossIntent { successor, through, writer_epoch: generation.epoch().0, order: order.to_vec() };
        if let CasOutcome::Conflict = self.records.reserve_loss(&self.cell, prior, intent).await? {
            return Err(head_moved(db, "another order reserved this standing"));
        }
        Ok(())
    }

    /// Declares the log of `db` lost, and checks the proof that it ended at `through`.
    async fn end_lost_log(&self, db: Db, through: u64) -> Result<()> {
        let log = self.own.log.as_ref();
        let id = DatabaseId::from(db.0);
        let cut = log.admin().declare_loss(id).await.map_err(MutationError::anomaly)?;
        let verified = log.verify_loss(id, cut.proof()).map_err(StorageRefusal::anomaly)?;
        let cursor = verified.cursor();
        if cursor != cut.cursor() || !loss_step::ends_at_cut(cursor.database() == id, cursor.through().0, through) {
            return Err(crate::lifecycle::pool_heads::seal_unsettled(db));
        }
        Ok(())
    }

    /// The cut that `successor` shares with the lost database that it continues. The version is the one its lineage register
    /// was given before its birth root, and the time is that of the root. Neither is written again while the successor
    /// exists, so every call that finishes the loss reads the same cut. Its head would not do: the first writer, a restore
    /// or a move replaces that. `None` for a database that continues none, or whose disposal deleted the two.
    pub(in crate::lifecycle) async fn surviving_cut(&self, successor: Db) -> Result<Option<rtdb_cell_registers::records::SurvivingCut>> {
        use rtdb_cell_registers::records::SurvivingCut;
        use rtdb_lineage::Birth;
        use rtdb_unit_store::lineage::lineage;

        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        let born_of = lineage(store.as_ref(), successor.0).await?.born_of;
        let Some(parent) = born_of.filter(|parent| parent.birth == Birth::DeclaredLoss) else { return Ok(None) };
        if parent.source_through == 0 { return Ok(Some(SurvivingCut::at(0, None))); }
        let Some(birth) = rtdb_fold_persisted::durable_roots::birth_object(store.as_ref(), successor.0).await? else { return Ok(None) };
        let time_micros = rtdb_fold_persisted::durable_roots::cold_root_time(&birth.root)?;
        Ok(Some(SurvivingCut::at(parent.source_through, time_micros)))
    }

    /// Writes the birth root of `successor` over the installed root of `lost`.
    pub(super) async fn loss_successor_root(
        &self, lost: Db, successor: Db, evidence: &decide::LossEvidence,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<RootImage> {
        // The edge is open, so a list of the forks of `lost` that does not name this successor saw an ended database before
        // this read (`RTDB.Cell.ForkList`).
        let standing = self.records.read_standing(&self.cell, lost).await?.ok_or_else(no_head)?;
        if standing.value.standing()?.is_ended() {
            return Err(Anomaly::gone(format!("{lost} has ended")));
        }
        decide::check_loss_evidence(evidence)?;
        let lost_log = self.own.log.as_ref();
        let durable = self.durable(lost).await?.ok_or_else(|| mismatched(lost))?;
        let installed = lost_log.durable_root(DatabaseId::from(lost.0)).await
            .map_err(StorageRefusal::anomaly)?.ok_or_else(|| mismatched(lost))?;
        if installed.cursor().through().0 != durable.through.0 || !installed.matches(&durable.root) {
            return Err(mismatched(lost));
        }
        let witnessed = lost_log.time_window().await?;
        let cold = match durable.basis.own_checkpoint() {
            Some(_) => {
                self.databases.reader_database(DatabaseId::from(lost.0)).await?.fork_lost(Arc::clone(&self.own.log), &installed, successor.0, witnessed.upper(), terms).await?
            }
            None => {
                let buffers = self.databases.opener().buffers();
                rtdb_fold_persisted::durable_roots::put_unflushed_loss_successor(buffers.object_store().as_ref(), lost.0, successor.0, witnessed).await?
            }
        };
        // A birth root carries the lost database's own terms, which its birth record gives as well.
        let root = cold.decode()?;
        if !loss_step::terms_stand(root.terms().map(|told| told == terms)) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::STATEMENT_UNRECORDED, format!("{lost}: its birth root and its birth record state differently")));
        }
        Ok(cold)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::{lifecycle::seats::movement::tests::TestDatabases, maintenance::due_store::DueStore, residency::Residency, test_support::hosted_cell::HostedCell};
    use rtdb_history::lineage::{AudienceDigest, BirthStatement, BirthTerms};

    #[tokio::test]
    async fn the_successor_of_an_ended_database_is_refused_as_gone() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let seats = Seats::new(SeatsParts {
            cell: Cell::new("cell"), pool: Pool::new("pool"), node: NodeId::new("node-1"), me: [1; 32],
            own: cell.logs().observer_pool(), databases: Arc::new(TestDatabases::of(&cell)),
            registers: DueStore::in_memory(), residency: Arc::new(Residency::new(8, 4)),
        });
        let (lost, successor) = (Db(uuid::Uuid::from_u128(0x70d)), Db(uuid::Uuid::from_u128(0x70e)));
        let ended = Standing::Ended(TerminalDecision::Dropped { end_position: 4 });
        assert!(matches!(seats.records.create_standing(&seats.cell, lost, None, &ended).await.unwrap(), CasOutcome::Applied(_)));
        let evidence = decide::LossEvidence {
            keepers: vec![1, 2], replaced: Vec::new(), terminated: vec!["i-0abc".into(), "i-0def".into()],
            statement: "both instances terminated in the console".into(), confirmed: true,
        };
        let terms = BirthTerms { statement: BirthStatement::new([0x5a; 32]).unwrap(), audience: AudienceDigest::new([0x5c; 32]) };

        let refused = seats.loss_successor_root(lost, successor, &evidence, terms).await.unwrap_err();
        assert_eq!(refused.code, Anomaly::gone("").code);
    }

    pub(in crate::lifecycle::seats) async fn acknowledge(writer: &rtdb_writer::WriterHandle) {
        use rtdb_tx::transact::{Cell as Written, Effects, GuardedWrite, Row, RowEffect, Window};
        use {rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value}, rtdb_domain::retry_identity::RetryIdentity};

        writer.transact(GuardedWrite {
            key: RetryIdentity::perpetual([1; 16]).unwrap(),
            require: vec![], window: Window::default(), requires: vec![], guards: vec![],
            then: Effects::rows(vec![RowEffect::Put {
                table: TableRef::new("public", "docs"),
                rows: vec![Row {
                    id: EntityId::Integer(1), valid: None,
                    cells: [("note".into(), Written::Value(Value::Utf8("acknowledged".into())))].into(),
                }],
                if_absent: false,
            }]),
            otherwise: Effects::default(), adapter: None, request_digest: None, request_memory: None,
            anchor: Default::default(),
        }.into()).await.unwrap();
    }
}
