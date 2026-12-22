//! Pool-side fence loss operations on an observed home writer epoch or committed fold.

use logkeeper_contract::effects::WallClock;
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
                if self.observe(db).await?.is_none_or(|head| head.writer_epoch != epoch) {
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
            SealAbsent { database, epoch } => {
                let db = Db(database.uuid());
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
                let absent = Permit::Absent { version: absence.subject().version(), writer: absence.subject().writer() };
                let over = self.seal_over(db, &observed.head, absent)?;
                let sealed = self.seal_hot(db, over, &observed.head, None).await?.map_err(log_error)?.into_head();
                Ok(FenceRecoveryAnswer::Through(sealed.value.recorded()))
            }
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
            Directory { database, namespace, after } => {
                let (_, register) = self.read_fence_fold(Db(database.uuid()), None).await?;
                let ledgers = register.ledgers().filter_map(|(ns, ledger, _)| (ns == namespace).then_some(ledger));
                let (ledgers, next) = scan_page(ledgers, after);
                Ok(FenceRecoveryAnswer::Directory { ledgers, next })
            }
        }
    }

    async fn read_fence_fold(&self, db: Db, marked: Option<FenceNamespace>) -> Result<(Lsn, FenceRegister)> {
        let observed = self.observe(db).await?.ok_or_else(registers_unavailable)?;
        let log = self.log(db);
        if let Some(namespace) = marked {
            let annex = log.read_annex(&observed.head).await.map_err(rtdb_log::log_error)?;
            if !annex.lineage_stamps.contains(&namespace.0) { return Err(registers_unavailable()); }
        }
        let opener = self.databases.opener();
        let opened = if matches!(observed.head.value, Head::End { .. }) {
            opener.sealed_reader_at_head(log, observed.head).await?
        } else {
            opener.reader_at_head(log, observed.head, opener.units()).await?
        };
        opened.applied_fence_floors().await
    }
}

fn scan_page(ordered: impl Iterator<Item = DatabaseId>, after: Option<DatabaseId>) -> (Vec<DatabaseId>, Option<DatabaseId>) {
    let mut ids = ordered.filter(|id| after.is_none_or(|after| *id > after));
    let page: Vec<_> = ids.by_ref().take(SCAN_PAGE).collect();
    let next = ids.next().and_then(|_| page.last().copied());
    (page, next)
}
