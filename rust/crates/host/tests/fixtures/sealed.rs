//! Register and terminal hold fixtures for retained reads.

use std::sync::Arc;

use rtdb_cell::{
    lifecycle::{acts::SealOutcome, pool_heads::PoolHeads},
    maintenance::due_store::DueStore,
    seal_history::StoredSealHistory,
    test_support::{cell_logs, claims},
};
use rtdb_cell_registers::{
    pool_logs::{PoolLogs, ScopedLog},
    records::{NameRecord, NamedRecord, Recorded, RecordedFloor, RetentionEdit, TerminalSealEvidenceRecord},
    standing::{KeptSeal, TerminalDecision},
};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_store::register::{CasOutcome, Db, Pool};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use super::hosted_cell::HostedCell;

const POOL: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.test/pool", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound));

/// The logs of the cell's one pool as a node that only reads them has them.
pub struct CellLogs(pub cell_logs::CellLogs);

#[async_trait::async_trait]
impl PoolLogs for CellLogs {
    async fn of(&self, pool: &Pool) -> Result<ScopedLog> {
        if pool.as_str() != "pool" {
            return Err(Anomaly::from_code(POOL, "Unknown pool"));
        }
        Ok(self.0.observer_pool())
    }
}

/// Binds `name` to `db`, whose standing [`HostedCell::create`] or a fork recorded.
pub async fn register_database(registers: &DueStore, name: &str, db: Db) {
    let (cell, pool) = (cell_logs::CellLogs::cell(), Pool::new("pool"));
    registers.control_records().create_named(&cell, db, &NamedRecord {
        birth_access: Some(rtdb_history::attachment::tenant_access::TenantAccess::Open),
        ..NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    registers.control_records().claim_route(&cell, name, &pool, db, true).await.unwrap();
    registers.control_records().put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
}

/// Raises the floor of `db` to `(position, time_micros)` by the last committed record.
pub async fn raise_floor(cell: &HostedCell, db: Db, (position, time_micros): (u64, i64)) {
    let prior = cell.logs().standing(db.0).await.unwrap();
    let through = cell.logs().committed(db.0).await.unwrap();
    let floor = RecordedFloor { position, time_micros: Some(time_micros), frame: Some(through.0) };
    let raised = cell.records().retain(&cell_logs::CellLogs::cell(), &prior, RetentionEdit::Raise {
        floor, image_through: prior.value.parked_at(through).map(|_| through),
    }).await.unwrap();
    assert!(matches!(raised, Recorded::Written(CasOutcome::Applied(_))));
}

/// The receipt of the packet at the parked end of `db`, from the archive, where the act that ends a database takes it.
async fn receipt_at(cell: &HostedCell, own: &ScopedLog, db: Db, through: Lsn) -> KeptSeal {
    let history = StoredSealHistory::new(Arc::clone(cell.store()), cell.storage().domain_name().into());
    let packet = history.packet_at(own, db, through).await.unwrap().expect("the archive holds the packet at the parked end");
    KeptSeal::decode(&[&packet.first().0.to_be_bytes()[..], &packet.proof().bytes].concat()).unwrap()
}

/// Ends the parked `db` in favour of `successor`, holding its history until `retain_until`, and answers the version of the cut.
pub async fn seal_with_hold(
    cell: &HostedCell,
    db: Db,
    successor: Db,
    floor: Option<(u64, i64)>,
    retain_until: Option<Timestamp>,
) -> u64 {
    if let Some(floor) = floor { raise_floor(cell, db, floor).await; }
    let (name, records, own) = (cell_logs::CellLogs::cell(), cell.records(), cell.logs().observer_pool());
    let parked = cell.logs().standing(db.0).await.unwrap().value;
    let through = cell.logs().committed(db.0).await.unwrap();
    let end = parked.parked_at(through).expect("the writer that parked the database said where");
    let evidence = TerminalSealEvidenceRecord {
        database: db,
        successor: successor.0,
        cut_version: end.version,
        cut_time_micros: end.time_micros,
        capture_digest: [9; 32],
        sealed_batch: Some(receipt_at(cell, &own, db, through).await),
        retain_for: if retain_until.is_some() { 3_600 } else { 0 },
        retain_until_micros: retain_until.map(|time| time.0),
    };
    let key = records.terminal_evidence_key(&name, db, parked.revision()).unwrap();
    assert!(matches!(records.terminal_evidence().create(&key, &evidence).await.unwrap(), CasOutcome::Applied(_)));
    let decision = TerminalDecision::Sealed {
        successor: successor.0,
        capture_digest: evidence.capture_digest,
        end_position: through.0,
        evidence_digest: evidence.digest(),
    };
    let heads = PoolHeads::new(name, Pool::new("pool"), own, records);
    assert!(matches!(heads.end_parked(db, parked.revision(), &decision).await.unwrap(),
        SealOutcome::Sealed { lsn, .. } if lsn == through.0));
    evidence.cut_version.0
}

/// The pool's one cut-view opener over `cell`'s pool log and storage, bounded as a test node's.
pub fn cut_views(cell: &HostedCell) -> rtdb_cell::cut_views::CutViews {
    rtdb_cell::cut_views::CutViews::new(
        Pool::new("pool"), cell.logs().observer_pool(), cell.records(), cell.storage().clone(), claims::kept(),
        rtdb_budget::memory::MemoryBudget::new(64 << 20), 1 << 20, 64,
    )
}

/// The pool's retained-history reads, opened through [`cut_views`].
pub fn sealed_changes_reader(cell: &HostedCell) -> rtdb_cell::head_access::SealedChangesReader {
    rtdb_cell::head_access::SealedChangesReader::new(cut_views(cell), cell.keepers().shared_identities())
}
