//! TERM-v1 `seal_terminal` serving: the decision is kept under `terminal/<cell>/<db>` and carried out on Logkeeper's
//! head as `Ending::Terminal` with the decision's memo.
//!
//! The control plane checks what only it knows before it asks: the expected head's recorded time, and that the successor
//! is a direct fork of the database at the expected cut.

use logkeeper_contract::{Lsn, Next, WriteError};
use rtdb_directory::{
    Cell, Db, Put, Registers, Tagged,
    registers::terminal::{Begin, TerminalDecision, TerminalRecord, TerminalRefusal, TerminalSeal},
};
use rtdb_log::{
    DatabaseLog,
    terminal::{self, Answer, TerminalMemo},
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use rtdb_log::WriterSeal;

/// How many times a decision re-reads a head that moved under its seal before it answers unavailable.
const SEAL_ATTEMPTS: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TerminalMode {
    Order,
    ReplayOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TerminalReply {
    /// This decision stands.
    Sealed(TerminalDecision),
    /// Another decision stands.
    Terminal(TerminalDecision),
    /// Nothing was decided; the refusal is kept as the attempt's audit.
    Refused(TerminalRefusal),
    /// A replay found no decision.
    NoDecision,
}

fn memo(decision: &TerminalDecision) -> TerminalMemo {
    TerminalMemo { successor: decision.successor.0, capture_digest: decision.capture_digest }
}

fn busy() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/terminal-deciding", "Another seal_terminal is deciding; retry")
}

fn undecided() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/terminal-undecided", "The seal's outcome is not settled yet; retry")
}

/// Decides `decision` for `log`'s database, or answers the decision that stands. A replay changes nothing. `parked` is
/// the writer's seal at the end of the segment the caller's own park just dropped, the exact seal of the decision's cut
/// when the park reached it.
pub async fn seal_terminal(
    registers: &Registers, cell: &Cell, log: &DatabaseLog, decision: TerminalDecision, mode: TerminalMode, parked: Option<&WriterSeal>,
) -> Result<TerminalReply> {
    let db = Db(log.database());
    let current = registers.terminals().terminal(cell, db).await?;
    if mode == TerminalMode::ReplayOnly {
        return Ok(match current.as_ref().and_then(|record| record.value.replay()) {
            Some(stands) if *stands == decision => TerminalReply::Sealed(*stands),
            Some(stands) => TerminalReply::Terminal(*stands),
            None => TerminalReply::NoDecision,
        });
    }
    let deciding = match TerminalRecord::begin(current.as_ref().map(|record| &record.value), decision) {
        Begin::Stands(stands) if stands == decision => return Ok(TerminalReply::Sealed(stands)),
        Begin::Stands(stands) => return Ok(TerminalReply::Terminal(stands)),
        Begin::Busy => return settle_other(registers, cell, log, current.ok_or_else(busy)?).await,
        Begin::Resume => current.ok_or_else(busy)?,
        Begin::Decide => {
            let record = TerminalRecord::Deciding(decision);
            match registers.terminals().put_terminal(cell, db, current.as_ref().map(|current| &current.tag), &record).await? {
                Put::Applied(tag) => Tagged { value: record, tag },
                Put::Conflict => return Err(busy()),
            }
        }
    };
    match seal(log, &memo(&decision), Lsn(decision.expected.position)).await? {
        Answer::Sealed { .. } => {
            keep_seal(registers, cell, log, &decision, parked).await?;
            settle(registers, cell, db, &deciding, deciding.value.sealed()).await?;
            Ok(TerminalReply::Sealed(decision))
        }
        Answer::HeadMoved { position } => refuse(registers, cell, db, &deciding, TerminalRefusal::HeadMoved { position: position.0 }).await,
        Answer::Gone => refuse(registers, cell, db, &deciding, TerminalRefusal::Gone).await,
        Answer::Terminal { .. } | Answer::Redecide { .. } => Err(Anomaly::fault("rtdb/terminal-register",
            "The head records a decision the terminal register does not")),
    }
}

/// Another decider's `Deciding` stands: if its seal reached the head, record it sealed and answer it; otherwise it is
/// still being decided.
async fn settle_other(registers: &Registers, cell: &Cell, log: &DatabaseLog, deciding: Tagged<TerminalRecord>) -> Result<TerminalReply> {
    let TerminalRecord::Deciding(other) = deciding.value else { return Err(busy()) };
    let head = log.head().await.map_err(rtdb_log::log_error)?;
    match terminal::replayed(&memo(&other), Lsn(other.expected.position), &head.value) {
        Some(Answer::Sealed { .. }) => {
            keep_seal(registers, cell, log, &other, None).await?;
            settle(registers, cell, Db(log.database()), &deciding, deciding.value.sealed()).await?;
            Ok(TerminalReply::Terminal(other))
        }
        _ => Err(busy()),
    }
}

/// The exact seal kept for `db`'s sealed decision: the writer's seal of the batch ending at its cut, with its segment
/// genesis. `None` where none could be had when the decision was made.
pub async fn terminal_seal(registers: &Registers, cell: &Cell, db: Db) -> Result<Option<WriterSeal>> {
    let Some(kept) = registers.terminals().terminal_seal(cell, db).await? else { return Ok(None) };
    WriterSeal::decode(&kept.sealed).map(Some)
        .ok_or_else(|| Anomaly::fault("rtdb/terminal-seal", "A terminal decision's kept seal does not decode"))
}

/// Keeps the exact seal of the batch ending at `decision`'s cut beside the terminal register, before the register
/// records the decision sealed: `parked` when it holds the cut, else the seal the keepers still hold with the batch.
/// A cut no batch holds, or one whose segment was dropped before the decision, keeps none.
async fn keep_seal(registers: &Registers, cell: &Cell, log: &DatabaseLog, decision: &TerminalDecision, parked: Option<&WriterSeal>)
    -> Result<()>
{
    let db = Db(log.database());
    if registers.terminals().terminal_seal(cell, db).await?.is_some() {
        return Ok(());
    }
    let at = Lsn(decision.expected.position);
    let seal = match parked.filter(|parked| parked.seal.is_some_and(|seal| seal.holds(at))) {
        Some(parked) => Some(parked.clone()),
        None if at.0 == 0 => None,
        None => log.seal_holding(at).await.map_err(rtdb_log::log_error)?
            .map(|(genesis, seal)| WriterSeal { genesis, seal: Some(seal) }),
    };
    let Some(sealed) = seal.and_then(|seal| seal.bytes()) else { return Ok(()) };
    // Create-only: a racing decider's kept seal is of the same batch, and stands.
    registers.terminals().keep_terminal_seal(cell, db, &TerminalSeal { sealed }).await?;
    Ok(())
}

async fn refuse(registers: &Registers, cell: &Cell, db: Db, deciding: &Tagged<TerminalRecord>, refusal: TerminalRefusal) -> Result<TerminalReply> {
    settle(registers, cell, db, deciding, deciding.value.refused(refusal)).await?;
    Ok(TerminalReply::Refused(refusal))
}

async fn settle(registers: &Registers, cell: &Cell, db: Db, observed: &Tagged<TerminalRecord>, next: Option<TerminalRecord>) -> Result<()> {
    let next = next.ok_or_else(|| Anomaly::fault("rtdb/terminal-register", "A terminal register settles only a decision being decided"))?;
    match registers.terminals().put_terminal(cell, db, Some(&observed.tag), &next).await? {
        Put::Applied(_) => Ok(()),
        // A retry of the same decision settled it first; the next request reads what it wrote.
        Put::Conflict => Ok(()),
    }
}

/// Seals the head with the decision, re-reading the head after an unknown outcome or a head that moved while open.
async fn seal(log: &DatabaseLog, memo: &TerminalMemo, expected_end: Lsn) -> Result<Answer> {
    for _ in 0..SEAL_ATTEMPTS {
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        if let Some(answer) = terminal::replayed(memo, expected_end, &head.value) {
            return Ok(answer);
        }
        log.check_head(&head.value).map_err(|_| rtdb_log::fence_refused())?;
        let next = Next::End(terminal::decision(expected_end, memo.encode()));
        match log.heads.seal(&log.db, head.version, next).await {
            Ok(sealed) => {
                let sealed = sealed.into_head();
                return terminal::replayed(memo, expected_end, &sealed.value).ok_or_else(|| Anomaly::fault(
                    "rtdb/terminal-seal", "Logkeeper's terminal seal installed another head"));
            }
            Err(WriteError::Definite(refusal)) => match terminal::refused(memo, refusal.clone()) {
                Some(Answer::Redecide { .. }) => continue,
                Some(answer) => return Ok(answer),
                None => return Err(rtdb_log::log_error(refusal)),
            },
            // The next read of the head settles whether the seal landed (API-v1 §5.3).
            Err(WriteError::Unknown(_)) => continue,
        }
    }
    Err(undecided())
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;
    use logkeeper_contract::{CellId, NoRoots, NodeId, PoolId, Scope};
    use logkeeper_testkit::MemoryLog;
    use rtdb_directory::{FileStore, registers::terminal::TerminalCut};
    use uuid::Uuid;

    use super::*;

    struct Fixture {
        registers: Registers,
        cell: Cell,
        log: DatabaseLog,
    }

    async fn parked() -> Fixture {
        let world = MemoryLog::world(Duration::from_millis(100));
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() };
        let handle = MemoryLog::handle(&world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots));
        let verifier = world.lock().unwrap().identities();
        let log = DatabaseLog::open(Arc::new(handle), verifier, None, &scope, Uuid::from_u128(1));
        log.heads.create(&log.db, Bytes::from_static(b"root")).await.unwrap();
        Fixture { registers: Registers::new(Arc::new(FileStore::in_memory())), cell: Cell::new("cell"), log }
    }

    fn decision(successor: u128, position: u64) -> TerminalDecision {
        TerminalDecision {
            successor: Db(Uuid::from_u128(successor)),
            expected: TerminalCut { position, time_micros: None },
            capture_digest: [7; 32],
        }
    }

    impl Fixture {
        async fn ask(&self, decision: TerminalDecision, mode: TerminalMode) -> TerminalReply {
            seal_terminal(&self.registers, &self.cell, &self.log, decision, mode, None).await.unwrap()
        }
    }

    #[tokio::test]
    async fn a_refused_seal_replays_no_decision_and_an_ordered_retry_seals_and_replays_the_seal() {
        let x = parked().await;
        let moved = decision(2, 5);
        assert_eq!(x.ask(moved, TerminalMode::Order).await, TerminalReply::Refused(TerminalRefusal::HeadMoved { position: 0 }));
        assert_eq!(x.ask(moved, TerminalMode::ReplayOnly).await, TerminalReply::NoDecision, "a refused key holds no decision");
        assert!(matches!(x.log.head().await.unwrap().value, logkeeper_contract::Head::Cold { .. }), "a refusal changes nothing");
        let at_head = decision(2, 0);
        assert_eq!(x.ask(at_head, TerminalMode::Order).await, TerminalReply::Sealed(at_head));
        assert_eq!(x.ask(at_head, TerminalMode::ReplayOnly).await, TerminalReply::Sealed(at_head));
        assert_eq!(x.ask(at_head, TerminalMode::Order).await, TerminalReply::Sealed(at_head), "an identical request answers again");
        assert_eq!(x.ask(decision(3, 0), TerminalMode::Order).await, TerminalReply::Terminal(at_head), "the decision stands");
    }

    #[tokio::test]
    async fn a_replay_after_the_sealed_database_is_dropped_answers_the_seal() {
        let x = parked().await;
        let sealed = decision(2, 0);
        assert_eq!(x.ask(sealed, TerminalMode::Order).await, TerminalReply::Sealed(sealed));
        x.registers.terminals().drop_terminal(&x.cell, Db(x.log.database())).await.unwrap().expect("a sealed decision drops");
        assert_eq!(x.ask(sealed, TerminalMode::ReplayOnly).await, TerminalReply::Sealed(sealed));
        let head = x.log.head().await.unwrap();
        assert!(crate::LogEnded::read(&x.registers, &x.cell, x.log.database(), &head.value).await.is_ok(),
            "a sealed database is disposed after its drop");
    }

    #[tokio::test]
    async fn a_terminally_sealed_database_that_was_never_dropped_is_never_disposed() {
        let x = parked().await;
        let sealed = decision(2, 0);
        assert_eq!(x.ask(sealed, TerminalMode::Order).await, TerminalReply::Sealed(sealed));
        let head = x.log.head().await.unwrap();
        assert_eq!(crate::LogEnded::read(&x.registers, &x.cell, x.log.database(), &head.value).await.unwrap_err().code,
            crate::NOT_ENDED);
    }
}
