use std::sync::Arc;

use rtdb_cell::{decide::Outcome, wire::TerminalAnswer};
use rtdb_value::coord::TerminalCut;
use rtdb_store::{register::Db, directory::registers::terminal::{TerminalDecision}};
#[allow(dead_code)]
mod support;

use support::cell::{FakeStorage, SharedLog, key, node, pool, registers};

#[tokio::test]
async fn terminal_retention_cannot_exceed_the_standard_tier_cap() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let node = node(&registers, &storage, vec![(pool("p"), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let lifecycle = &node.lifecycle;
    let Outcome::Created { db } = lifecycle.create("orders", rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap() else {
        panic!("expected a newly created database");
    };
    let decision = TerminalDecision {
        retain_for: 35 * 86_400 + 1,
        ..TerminalDecision::successor(Db(uuid::Uuid::new_v4()), TerminalCut { position: 0, time_micros: None }, [5; 32])
    };
    assert_eq!(lifecycle.seal_terminal("orders", decision, false).await.unwrap_err().code, "rtdb.multi/terminal-retention");
    assert!(registers.shared().terminals().terminal(lifecycle.cell(), db).await.unwrap().is_none());
}

#[tokio::test]
async fn a_plain_drop_refuses_a_terminal_seal_without_creating_a_register() {
    let registers = registers();
    let storage = Arc::new(FakeStorage::default());
    let node = node(&registers, &storage, vec![(pool("p"), SharedLog::default().as_writer(key(1)))], "x", key(1));
    let lifecycle = &node.lifecycle;
    let Outcome::Created { db } = lifecycle.create("orders", rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap() else {
        panic!("expected a newly created database");
    };
    assert_eq!(lifecycle.end(db).await.unwrap(), Outcome::Done);

    let decision = TerminalDecision::successor(
        Db(uuid::Uuid::new_v4()), TerminalCut { position: 0, time_micros: None }, [5; 32],
    );
    assert_eq!(
        lifecycle.seal_terminal("orders", decision, false).await.unwrap(),
        (Outcome::Done, Some(TerminalAnswer::Gone)),
    );
    assert!(registers.shared().terminals().terminal(lifecycle.cell(), db).await.unwrap().is_none());
}
