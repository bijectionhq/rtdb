//! Register and terminal hold fixtures for retained reads.

use std::sync::Arc;

use logkeeper_contract::Head;
use rtdb_cell::PoolLogs;
use rtdb_cell::lifecycle::{acts::SealOutcome, pool_heads::PoolHeads};
use rtdb_cell_records::records::{NameRecord, NamedRecord, TerminalSealEvidenceRecord};
use rtdb_cell_due::due_store::DueStore;
use rtdb_log::{PoolLog, restorable_floor::RestorableFloor, terminal_register::{ScopedTerminalRecord, TerminalDecision, TerminalRecord, TerminalRegisters, cas_at}};
use rtdb_store::register::{CasOutcome, Cell, Db, Pool};
use rtdb_value::{coord::TerminalCut, error::{Anomaly, Result}, timestamp::Timestamp};

const POOL: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.test/pool", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound));

pub struct CellLogs(pub super::cell_logs::CellLogs);

#[async_trait::async_trait]
impl PoolLogs for CellLogs {
    async fn of(&self, pool: &Pool) -> Result<PoolLog> {
        if pool.as_str() != "pool" {
            return Err(Anomaly::from_code(POOL, "Unknown pool"));
        }
        Ok(self.0.observer(uuid::Uuid::nil()).pool())
    }
}

pub async fn register_database(registers: &DueStore, name: &str, db: Db) {
    let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
    registers.control_records().create_named(&cell, db, &NamedRecord {
        birth_access: Some(rtdb_attachment::tenant_access::TenantAccess::Open),
        ..NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    }).await.unwrap();
    registers.control_records().claim_route(&cell, name, &pool, db, true).await.unwrap();
    registers.control_records().put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
}

pub async fn seal_with_hold(
    logs: &CellLogs,
    registers: &DueStore,
    name: &str,
    db: Db,
    successor: Db,
    floor: Option<(u64, i64)>,
    retain_until: Option<Timestamp>,
) -> u64 {
    let cell = Cell::new("cell");
    let pool = Pool::new("pool");
    let own = logs.of(&pool).await.unwrap();
    let log = own.database(db.0);
    let parked = match floor {
        Some((position, time_micros)) => {
            let observed = log.observe_head().await.unwrap();
            log.raise_restorable_floor(observed, RestorableFloor { position, time_micros: Some(time_micros) }, logkeeper_contract::Lsn(position)).await.unwrap()
        }
        None => log.head().await.unwrap(),
    };
    let Head::Sealed { cut: sealed, .. } = &parked.value else { panic!("expected a parked head before terminal seal") };
    let through = sealed.through;
    let retain_for = if retain_until.is_some() { 3_600 } else { 0 };
    let capture_digest = [9; 32];
    let recorded = log.observe_head().await.unwrap();
    assert_eq!(recorded.head.version, parked.version);
    let frame = rtdb_fold_persisted::history::evidence::live_frame(&log, &recorded, through).await.unwrap()
        .expect("the keepers hold the frame at the parked end");
    let version = frame.home_version(&rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap();
    let cut = TerminalCut { position: version.0, time_micros: recorded.cut.time_micros };
    let evidence = TerminalSealEvidenceRecord {
        database: db,
        successor: successor.0,
        cut_version: version,
        cut_time_micros: cut.time_micros,
        capture_digest,
        sealed_batch: Some(rtdb_cell_records::standing::KeptSeal::of(&frame).unwrap()),
        split_children: Vec::new(),
        split_source: None,
        retain_for,
        retain_until_micros: retain_until.map(|time| time.0),
    };
    let records = registers.control_records();
    let evidence_key = records.terminal_evidence_key(&cell, db, parked.version.0).unwrap();
    assert!(matches!(records.terminal_evidence().create(&evidence_key, &evidence).await.unwrap(), CasOutcome::Applied(_)));
    let standing = rtdb_cell_records::standing::TerminalDecision::Sealed {
        successor: successor.0,
        capture_digest,
        end_position: through.0,
        evidence_digest: evidence.digest(),
    };
    let heads = PoolHeads::new(cell.clone(), pool.clone(), own, Arc::new(CellLogs(logs.0.clone())), records);
    assert!(matches!(heads.end_parked(db, parked.version.0, &standing).await.unwrap(),
        SealOutcome::Sealed { lsn, .. } if lsn == through.0));
    let decision = TerminalDecision { retain_for, ..TerminalDecision::successor(successor, cut, capture_digest) };
    let scoped = ScopedTerminalRecord {
        pool,
        name: name.into(),
        record: TerminalRecord::Sealed(decision),
        retain_until,
    };
    let key = TerminalRegisters::terminal_key(&cell, db).unwrap();
    assert!(matches!(cas_at(registers.directory().shared().objects(), rtdb_store::register::Expected::at(&key, None).unwrap(), &scoped, 6).await.unwrap(), CasOutcome::Applied(_)));
    cut.position
}

/// The pool's one cut-view opener over `cell`'s pool log and storage, bounded as a test node's.
pub fn cut_views(cell: &super::hosted_cell::HostedCell) -> rtdb_cell::cut_views::CutViews {
    rtdb_cell::cut_views::CutViews::new(
        Pool::new("pool"), cell.logs().observer(uuid::Uuid::nil()).pool(), cell.storage().clone(),
        rtdb_budget::memory::MemoryBudget::new(64 << 20), 1 << 20, 64,
    )
}

/// The pool's retained-history reads, opened through [`cut_views`].
pub fn sealed_changes_reader(cell: &super::hosted_cell::HostedCell) -> rtdb_cell::head_access::SealedChangesReader {
    rtdb_cell::head_access::SealedChangesReader::new(cut_views(cell))
}
