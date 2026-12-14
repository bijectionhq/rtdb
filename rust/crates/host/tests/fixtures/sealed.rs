//! Register and terminal hold fixtures for retained reads.

use std::sync::Arc;

use logkeeper_contract::{Ending, Head, Next};
use rtdb_cell::{PoolLogs, records::{NameRecord, NamedRecord}, registers::Registers};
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
        Ok(PoolLog::new(Arc::new(self.0.handle(0)), self.0.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, super::cell_logs::CellLogs::scope()))
    }
}

pub async fn register_database(registers: &Registers, name: &str, db: Db) {
    let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
    registers.control_records().create_named(&cell, db, &NamedRecord {
        birth_access: Some(rtdb_database::attached::TenantAccess::Open),
        ..NamedRecord::new(name)
    }).await.unwrap();
    registers.control_records().claim_route(&cell, name, &pool, db, true).await.unwrap();
    registers.control_records().put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
}

pub async fn seal_with_hold(
    logs: &CellLogs,
    registers: &Registers,
    name: &str,
    db: Db,
    successor: Db,
    floor: Option<(u64, i64)>,
    retain_until: Option<Timestamp>,
) -> u64 {
    let log = logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let parked = match floor {
        Some((position, time_micros)) => {
            let observed = log.observe_head().await.unwrap();
            log.raise_restorable_floor(observed, RestorableFloor { position, time_micros: Some(time_micros) }, logkeeper_contract::Lsn(position)).await.unwrap()
        }
        None => log.head().await.unwrap(),
    };
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) = parked.value else {
        panic!("expected a parked head before terminal seal");
    };
    let decision = TerminalDecision {
        retain_for: if retain_until.is_some() { 3_600 } else { 0 },
        ..TerminalDecision::successor(successor, TerminalCut { position: through.0, time_micros: None }, [9; 32])
    };
    let end = Next::End(Ending::Terminal {
        expected_end: through,
        memo: decision.memo().unwrap().encode().into_bytes(),
    });
    log.heads.seal(logkeeper_contract::SealEnvelope::new(&log.db, parked.version, end)).await.unwrap();
    let scoped = ScopedTerminalRecord {
        pool: Pool::new("pool"),
        name: name.into(),
        record: TerminalRecord::Sealed(decision),
        retain_until,
    };
    let key = TerminalRegisters::terminal_key(&Cell::new("cell"), db).unwrap();
    assert!(matches!(cas_at(registers.shared().objects(), &key, None, &scoped, 6).await.unwrap(), CasOutcome::Applied(_)));
    through.0
}
