use std::{sync::Arc, time::Duration};

use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
use rtdb_trust::principal::Principal;
use rtdb_session::{StatementOptions, session::Session};
use tokio_util::sync::CancellationToken;

use super::*;

const MEMORY: usize = 512 << 20;

fn session(database: &MemoryDatabase) -> Session {
    let principal = Principal::embedded_owner(database.node().memory()).unwrap();
    let mut session = database.node().session(database.catalog(), principal).unwrap();
    session.state_mut().finish_opening();
    session
}

async fn write(session: &mut Session, sql: &str) {
    let (database, token) = (session.state().database().to_owned(), CancellationToken::new());
    let read = session.prepare_statement_read_for(&database, &token).await.unwrap();
    let prepared = read.binding().prepare(StatementOptions::in_public(), sql, session.shared_plans()).unwrap();
    session.state_mut().schedule_uploaded_dml(&prepared, None, false).unwrap().await.unwrap();
}

async fn count(session: &mut Session, sql: &str) -> usize {
    let mut cursor = session.query_sql(sql, Vec::new()).await.unwrap();
    let mut rows = 0;
    while let Some(batch) = cursor.next_batch().await.unwrap() { rows += batch.as_record_batch().num_rows(); }
    rows
}

#[test]
fn a_database_serves_its_rows_until_its_shutdown() {
    let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
    let effects = det.effects();
    det.block_on(Box::pin(async move {
        let scratch = tempfile::tempdir().unwrap();
        let (database, driver) = open_simulated(effects, MEMORY, scratch.path()).await.unwrap();
        let runs = tokio::spawn(driver.run());
        database.serving().await.unwrap();
        let mut writer = session(&database);
        write(&mut writer, "INSERT INTO docs (_id, v) VALUES (1, 'one'), (2, 'two')").await;
        assert_eq!(count(&mut session(&database), "SELECT v FROM docs").await, 2);
        drop(writer);
        database.shutdown();
        runs.await.unwrap().unwrap();
        assert_eq!(database.serving().await.unwrap_err().code, rtdb_session::errors::NODE_CLOSED);
    }));
}

#[test]
fn a_database_keeps_its_rows_and_its_erases_over_the_rolls_of_its_log() {
    let det = DeterministicEffects::new(Seed(8), FaultPlan::empty()).unwrap();
    let effects = det.effects();
    det.block_on(Box::pin(async move {
        let clock = Arc::clone(effects.monotonic());
        let scratch = tempfile::tempdir().unwrap();
        let (database, driver) = open_simulated(effects, MEMORY, scratch.path()).await.unwrap();
        let runs = tokio::spawn(driver.run());
        database.serving().await.unwrap();
        let mut session = session(&database);
        write(&mut session, "INSERT INTO docs (_id, v) VALUES (1, 'one'), (2, 'two')").await;
        write(&mut session, "ERASE FROM docs WHERE _id = 1").await;
        for day in 0..3 {
            clock.sleep(Duration::from_secs(24 * 60 * 60)).await;
            write(&mut session, &format!("INSERT INTO days (_id) VALUES ({day})")).await;
        }
        assert_eq!(count(&mut session, "SELECT v FROM docs").await, 1);
        assert_eq!(count(&mut session, "SELECT _id FROM days").await, 3);
        drop(session);
        database.shutdown();
        runs.await.unwrap().unwrap();
    }));
}

#[test]
fn a_shutdown_before_the_birth_ends_the_driver() {
    let det = DeterministicEffects::new(Seed(9), FaultPlan::empty()).unwrap();
    let effects = det.effects();
    det.block_on(Box::pin(async move {
        let scratch = tempfile::tempdir().unwrap();
        let (database, driver) = open_simulated(effects, MEMORY, scratch.path()).await.unwrap();
        database.shutdown();
        assert_eq!(driver.run().await.unwrap_err().code, rtdb_session::errors::NODE_CLOSED);
        assert_eq!(database.serving().await.unwrap_err().code, rtdb_session::errors::NODE_CLOSED);
    }));
}

#[test]
fn a_budget_below_one_page_schema_for_the_sessions_is_refused() {
    let least = 2 * rtdb_format::batch::MAX_LAYOUT_BYTES;
    assert_eq!(execution_memory(least).unwrap().limit_bytes(), rtdb_format::batch::MAX_LAYOUT_BYTES);
    assert_eq!(storage_memory(least), rtdb_format::batch::MAX_LAYOUT_BYTES);
    assert_eq!(execution_memory(least + 1).unwrap().limit_bytes() + storage_memory(least + 1), least + 1);
    for bytes in [0, 1, least - 2] {
        assert_eq!(execution_memory(bytes).unwrap_err().code, rtdb_session::errors::INVALID_MEMORY_BUDGET, "{bytes}");
    }
}
