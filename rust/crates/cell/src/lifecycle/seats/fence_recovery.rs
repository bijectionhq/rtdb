//! Pool-side fence loss operations on an observed home writer epoch or committed fold.

#[path = "fence_recovery_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_recovery_step;
use fence_recovery_step as step;

use bijection_effects::WallClock;
use rtdb_typed::fence::{FenceNamespace, FenceRegister};

use rtdb_cell_records::fences::registers_unavailable;
use crate::fence_recovery_wire::{FenceRecoveryAnswer, FenceRecoveryRequest, LedgerScan, SCAN_PAGE, StampScan};
use crate::peer::node::HostLifecycleRead;

use super::*;

impl Seats {
    pub(crate) async fn recover_fences(&self, read: HostLifecycleRead<FenceRecoveryRequest>, wall: &dyn WallClock) -> Result<FenceRecoveryAnswer> {
        use FenceRecoveryRequest::*;
        match read.into_request() {
            Drain { database, epoch, namespace, rebuild } => {
                let db = Db(database.uuid());
                let seat = self.writer_for(db)?;
                if seat.handle().local_writer_epoch().await != Some(epoch) { return Err(registers_unavailable()); }
                let through = seat.writer().drain_fence_lineage(namespace, rebuild).await?;
                if self.observe(db).await?.is_none_or(|head| head.writer_epoch.0 != epoch) {
                    return Err(registers_unavailable());
                }
                Ok(FenceRecoveryAnswer::Through(through))
            }
            Resume { database, epoch, namespace, rebuild } => {
                if let Some(seat) = self.held(Db(database.uuid()))
                    && seat.handle().local_writer_epoch().await == Some(epoch)
                {
                    seat.writer().resume_fence_lineage(namespace, rebuild).await?;
                }
                Ok(FenceRecoveryAnswer::Resumed)
            }
            SealAbsent { database, epoch } => Ok(FenceRecoveryAnswer::Through(self.seal_absent(Db(database.uuid()), WriterEpoch(epoch), wall).await?)),
            Ledger { database, namespace, through, after } => {
                let (read, register) = self.read_fence_fold(Db(database.uuid()), Some(namespace)).await?;
                if read < through { return Err(registers_unavailable()); }
                let authority = register.authority(namespace);
                Ok(FenceRecoveryAnswer::Ledger(LedgerScan {
                    through: read,
                    floor: authority.map(|held| held.floor()),
                    stamp: authority.and_then(|held| held.highest_stamp()).map(|stamp| {
                        let (sealed_ids, next) = scan_page(stamp.sealed_ids().iter().copied(), after);
                        StampScan { issuer: stamp.issuer(), sealed_below: stamp.sealed_below(), sealed_ids, next }
                    }),
                }))
            }
            Directory { database, namespace, through, after } => {
                let (read, register) = self.read_fence_fold(Db(database.uuid()), None).await?;
                if read < through { return Err(registers_unavailable()); }
                let ledgers = register.ledgers().filter_map(|(ns, ledger, _)| (ns == namespace).then_some(ledger));
                let (ledgers, next) = scan_page(ledgers, after);
                Ok(FenceRecoveryAnswer::Directory { through: read, ledgers, next })
            }
        }
    }

    /// Seals over the home of `db` at the writer `epoch`, once one exact read proves that writer gone. Answers what the head records.
    pub(super) async fn seal_absent(&self, db: Db, epoch: WriterEpoch, wall: &dyn WallClock) -> Result<Lsn> {
        let observed = self.observe(db).await?.ok_or_else(registers_unavailable)?;
        if observed.writer_epoch != epoch { return Err(registers_unavailable()); }
        // A quarantined head waits for its resolution. The seal refuses a mark that lands after this read,
        // because it compares the control section of the head judged here.
        Standing::read_live(&self.log(db), &observed.head).await?.require_unquarantined(db)?;
        let subject = HotWriter::bound(&self.log(db), &observed.head).ok_or_else(registers_unavailable)?;
        let deadline = &DispatchBudget::standard(self.own.monotonic());
        let NamedWriter::Absent(absence) =
            Membership::exact_writer_standing(&self.records, &self.cell, self.pool(), subject, wall, deadline).await
        else {
            return Err(registers_unavailable());
        };
        absence.trace_nomination();
        let over = self.seal_over(db, &observed.head, Permit::from(&absence))?;
        let way = self.look_unopened(&self.log(db), &observed.head).await?;
        let sealed = self.seal_hot(db, over, &observed.head, &way, None).await?.map_err(log_error)?.into_head();
        Ok(sealed.value.recorded())
    }

    async fn read_fence_fold(&self, db: Db, marked: Option<FenceNamespace>) -> Result<(Lsn, FenceRegister)> {
        let observed = self.observe(db).await?.ok_or_else(registers_unavailable)?;
        let log = self.log(db);
        if let Some(namespace) = marked {
            let annex = log.read_annex(&observed.head).await.map_err(rtdb_log::log_error)?;
            if !annex.lineage_stamps.contains(&namespace.0) { return Err(registers_unavailable()); }
        }
        let opener = self.databases.opener();
        let opened = if matches!(observed.head.value, Head::Ended { .. }) {
            opener.sealed_reader_at_head(log, observed.into_head()).await?
        } else {
            opener.reader_at_head(log, observed.into_head(), opener.units()).await?
        };
        opened.applied_fence_floors().await
    }
}

fn scan_page(ordered: impl Iterator<Item = DatabaseId>, after: Option<DatabaseId>) -> (Vec<DatabaseId>, Option<DatabaseId>) {
    // DatabaseId orders its bytes lexicographically.
    let first = step::lower_bound(after.map(|id| u128::from_be_bytes(id.0)));
    let mut page = Vec::new();
    let mut more = false;
    for id in ordered {
        match step::page_action(first, u128::from_be_bytes(id.0), page.len(), SCAN_PAGE) {
            step::Action::Skip => continue,
            step::Action::Emit => page.push(id),
            step::Action::More => {
                more = true;
                break;
            }
        }
    }
    let next = step::resume_index(page.len(), more).and_then(|i| page.get(i).copied());
    (page, next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cell_due::due_store::DueStore;
    use rtdb_cell_records::standing::{Quarantine, StandingEvent};
    use uuid::Uuid;
    use crate::{residency::Residency, test_support::hosted_cell::HostedCell};
    use super::super::movement::tests::TestDatabases;

    #[test]
    fn ledger_pages_exclude_the_cursor_and_only_resume_with_lookahead() {
        let ids = (0..=SCAN_PAGE).map(|i| DatabaseId((i as u128).to_be_bytes()));
        let (first, cursor) = scan_page(ids.clone(), None);
        assert_eq!(first.len(), SCAN_PAGE);
        assert_eq!(cursor, first.last().copied());
        assert_eq!(scan_page(ids.clone(), cursor), (ids.skip(SCAN_PAGE).collect(), None));
        let end = DatabaseId([255; 16]);
        assert_eq!(scan_page([end].into_iter(), Some(end)), (Vec::new(), None));
    }

    /// The home's writer is gone and has no member record, so its absence is certain either way. Only the mark decides
    /// whether the rebuild may seal over it.
    #[tokio::test]
    async fn seal_absent_leaves_a_quarantined_head_to_its_resolution() {
        for marked in [false, true] {
            let cell = HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(10))).with_scoped_heads();
            let db = Db(Uuid::from_u128(0x709));
            cell.create(db.0).await;
            drop(cell.writer(db.0, 1).await);
            let log = cell.logs().observer(db.0);
            let mut before = log.observe_head().await.unwrap();
            if marked {
                let mark = Quarantine { evidence_digest: [7; 32], verified_through: None };
                let standing = Standing::read_live(&log, &before.head).await.unwrap()
                    .step(StandingEvent::RecordQuarantine(mark)).unwrap();
                log.compare_control_annex(before.head.clone(), standing.encode().unwrap()).await.unwrap();
                before = log.observe_head().await.unwrap();
            }
            let seats = Seats::new(SeatsParts {
                cell: Cell::new("cell"),
                pool: Pool::new("pool"),
                node: NodeId::new("node-2"),
                me: [2; 32],
                own: cell.logs().observer_pool(),
                databases: Arc::new(TestDatabases::of(&cell)),
                registers: DueStore::in_memory(),
                residency: Arc::new(Residency::new(8, 4)),
            });
            let wall = rtdb_effects::system::wall();
            if marked {
                let refused = seats.seal_absent(db, before.writer_epoch, wall.as_ref()).await.err().expect("a marked head waits");
                assert_eq!(refused.code.name, rtdb_value::error::WRITER_QUARANTINED);
                assert_eq!(log.observe_head().await.unwrap().head, before.head, "the marked head is untouched");
            } else {
                tokio::time::timeout(Duration::from_secs(30), async {
                    while seats.seal_absent(db, before.writer_epoch, wall.as_ref()).await.is_err() {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }).await.expect("the same absence seals an unmarked head once its writer is silent");
                assert!(log.observe_head().await.unwrap().head.version > before.head.version);
            }
        }
    }
}
