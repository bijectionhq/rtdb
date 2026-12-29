use super::*;

use rtdb_cell_registers::{
    records::{DropBasis, DropCounters, DropOrder, DropOrigin, DropRecord, EndingOrder},
    registers::Registers, standing::Standing,
};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_store::register::Cell;

use crate::observed::LogPlace;

fn key(n: u8) -> [u8; 32] { [n; 32] }

fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }

fn evidence() -> LossEvidence {
    LossEvidence { keepers: vec![1, 2], terminated: vec!["i-1".into()], statement: "terminated".into(), confirmed: true }
}

/// What a read finds of a database with `standing` while the log of the pool says `log`.
async fn observed(standing: Standing, log: LogPlace) -> Observed {
    let (records, cell) = (Registers::in_memory().control_records(), Cell::new("one"));
    records.create_standing(&cell, db(1), &Standing::at_birth()).await.unwrap();
    let mut record = records.read_standing(&cell, db(1)).await.unwrap().unwrap();
    if standing.is_ended() {
        let order = EndingOrder::Drop(DropOrder {
            name: None, quarantine: None, last_masking: 3,
            record: DropRecord {
                unreadable_by_micros: 90, admitted_at_micros: None, origin: DropOrigin::default(), basis: DropBasis::Unbound,
                counters: DropCounters::default(),
            },
        });
        records.end_at(&cell, &record, 3, order).await.unwrap();
        record = records.read_standing(&cell, db(1)).await.unwrap().unwrap();
    }
    let standing = record.value.standing().unwrap();
    Observed { db: db(1), record, standing, log }
}

fn dropped() -> Standing { Standing::Ended(rtdb_cell_registers::standing::TerminalDecision::Dropped { end_position: 3 }) }

fn parked() -> LogPlace { LogPlace::Parked { through: Lsn(3), digest: [7; 32] } }

#[tokio::test]
async fn a_parked_database_is_acted_on_at_the_version_of_its_standing() {
    assert_eq!(place(&observed(Standing::at_birth(), parked()).await, &key(1)), Some(Place::Parked { version: 1 }));
}

#[tokio::test]
async fn only_a_live_database_can_have_left_the_pool() {
    assert_eq!(place(&observed(Standing::at_birth(), LogPlace::Absent).await, &key(1)), None);
    for log in [LogPlace::Absent, parked(), LogPlace::Over { through: Lsn(3) }] {
        assert_eq!(place(&observed(dropped(), log).await, &key(1)), Some(Place::Ended { moved: None }), "an end is not a move");
    }
}

#[test]
fn a_wake_answers_without_a_writer_when_another_node_writes_unless_it_fails_over() {
    assert_eq!(wake(&Place::Writer(key(2)), 1, Permit::Own), Wake::Answer(Outcome::Redirect { writer: key(2) }));
    assert_eq!(wake(&Place::Writer(key(2)), 1, Permit::Absent { version: 1, writer: key(2) }), Wake::Seal);
    for open in [Place::Here, Place::Parked { version: 1 }, Place::Unseated { version: 1 }] {
        assert_eq!(wake(&open, 1, Permit::Own), Wake::Seal);
    }
    assert_eq!(wake(&Place::Ended { moved: Some(Pool::new("b")) }, 1, Permit::Unborn { version: 1 }), Wake::Answer(Outcome::Elsewhere { pool: Pool::new("b") }));
    assert_eq!(wake(&Place::Ended { moved: None }, 1, Permit::Unborn { version: 1 }), Wake::Answer(Outcome::Gone));
}

#[test]
fn only_a_failover_gives_up_a_withdrawn_writer() {
    assert!(keeps_writer(false, true));
    assert!(keeps_writer(true, false));
    assert!(!keeps_writer(true, true));
}

#[test]
fn a_loss_needs_distinct_named_keepers_confirmed_terminated() {
    assert!(evidence().is_complete());
    assert!(LossEvidence { keepers: vec![1], ..evidence() }.is_complete(), "whether the log is lost without them is the backend's to say");
    assert!(!LossEvidence { keepers: vec![], ..evidence() }.is_complete());
    assert!(!LossEvidence { keepers: vec![1, 1], ..evidence() }.is_complete());
    assert!(!LossEvidence { terminated: vec![], ..evidence() }.is_complete());
    assert!(!LossEvidence { confirmed: false, ..evidence() }.is_complete());
    assert!(!LossEvidence { statement: " ".into(), ..evidence() }.is_complete());
}

#[test]
fn the_word_of_an_operator_reads_back_as_it_was_given() {
    let given = LossEvidence::from_operator(vec!["0a".into(), "ff".into()], vec!["i-1".into()], "terminated".into(), true).unwrap();
    assert_eq!(given.keepers, [0x0a, 0xff]);
    assert_eq!(serde_json::from_slice::<LossEvidence>(&serde_json::to_vec(&given).unwrap()).unwrap(), given);
    let refused = LossEvidence::from_operator(vec!["keeper".into()], vec![], String::new(), true).unwrap_err();
    assert_eq!(refused.code, rtdb_cell_registers::errors::LOSS_EVIDENCE);
}

#[test]
fn a_successor_with_no_recorded_cut_is_refused_for_a_retry() {
    assert_eq!(successor_unrecorded(db(2)).category(), rtdb_value::error::AnomalyCategory::Unavailable, "retryable");
    assert_eq!(successor_unrecorded(db(2)).code, rtdb_cell_registers::errors::TERMINAL_SUCCESSOR_UNRECORDED);
}

#[test]
fn a_quiet_window_leaves_a_declared_loss_room_to_answer() {
    assert!(QuietWindow::admit(Duration::from_millis(10_000)).is_ok(), "the cell module's default");
    assert!(QuietWindow::admit(Duration::from_millis(59_699)).is_ok());
    assert_eq!(QuietWindow::admit(Duration::from_millis(59_700)).unwrap_err().code, rtdb_cell_registers::errors::QUIET_WINDOW);
    assert!(QuietWindow::admit(Duration::from_secs(119)).is_err(), "the wait would end inside the call and leave no time for the rest");
    assert!(QuietWindow::admit(Duration::from_millis(u64::MAX)).is_err());
}
