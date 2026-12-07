//! Orders a terminal decision through the terminal register and settles it against the Logkeeper head.

use rtdb_store::PutOutcome;
use logkeeper_contract::{Checkpoint, CheckpointEvidence, DbId, DbRef, EndCause, Ending, Head, Lsn, Next, PoolId,
    Refusal, Versioned, WriteError};
use rtdb_store::directory::{Cell, Db, Pool, Tagged, registers::{parked_seal::ParkedSeal, terminal::{Begin, ScopedTerminalRecord, TerminalCause, TerminalDecision, TerminalEvidence, TerminalRecord, TerminalRefusal}}};
use crate::registers::Registers;
use rtdb_log::{
    DatabaseLog, KeeperWitness, WitnessSource as _,
    terminal::{self, Answer},
};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result, TERMINAL_UNSEALED}, timestamp::Timestamp};

use rtdb_log::writer_seal::WriterSeal;

/// How many times a decision re-reads a head that moved under its seal before it answers unavailable.
const SEAL_ATTEMPTS: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TerminalMode {
    Order,
    Recover,
    ReplayOnly,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum TerminalReply {
    /// This decision stands.
    Sealed(TerminalDecision),
    /// Another decision stands.
    Terminal(TerminalDecision),
    /// Nothing was decided.
    Refused(TerminalRefusal),
    /// A replay found no decision.
    NoDecision,
    /// A replay found no terminal register.
    NoRecord,
}

fn standing(stands: TerminalDecision, asked: &TerminalDecision) -> TerminalReply {
    if &stands == asked {
        TerminalReply::Sealed(stands)
    } else if matches!(stands.cause, TerminalCause::Split { .. }) {
        TerminalReply::Refused(TerminalRefusal::Ended)
    } else {
        TerminalReply::Terminal(stands)
    }
}

fn replayed(decision: &TerminalDecision, head: &Head) -> Option<Answer> {
    if decision.matches_head(head) {
        return Some(Answer::Sealed { end: Lsn(decision.expected.position) });
    }
    if matches!(head, Head::End { cause: EndCause::Split { .. }, .. }) {
        return Some(Answer::Ended);
    }
    if let Some(memo) = decision.memo() {
        return terminal::replayed(&memo, Lsn(decision.expected.position), head);
    }
    matches!(head, Head::End { .. }).then_some(Answer::Gone)
}

fn busy() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/terminal-deciding", "Another seal_terminal is deciding; retry")
}

fn undecided() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/terminal-undecided", "The seal's outcome is not settled yet; retry")
}

/// Decides `decision` for `log`'s database, or answers the decision that stands. A replay changes nothing. `parked` is
/// the writer's seal of the batch holding the cut of the parked or ended head the caller observed.
pub(super) async fn seal_terminal(
    registers: &Registers, cell: &Cell, log: &DatabaseLog, name: &str, decision: TerminalDecision,
    mode: TerminalMode, parked: Option<&WriterSeal>,
) -> Result<TerminalReply> {
    let db = Db(log.database());
    let current = registers.shared().terminals().terminal(cell, db).await?;
    if current.as_ref().is_some_and(|record| record.value.pool.as_str() != log.db.pool.as_str()) {
        return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/terminal-pool",
            "The terminal decision belongs to another pool"));
    }
    if mode == TerminalMode::ReplayOnly {
        let Some(current) = current else { return Ok(TerminalReply::NoRecord) };
        return Ok(match current.value.record.replay() {
            Some(stands) => standing(stands.clone(), &decision),
            None => TerminalReply::NoDecision,
        });
    }
    let record = current.as_ref().map(|record| &record.value.record);
    if mode == TerminalMode::Recover && matches!(record, None | Some(TerminalRecord::Refused { .. })) {
        return Ok(TerminalReply::Refused(TerminalRefusal::Gone));
    }
    let deciding = match TerminalRecord::begin(record, &decision) {
        Begin::Stands(stands) => return Ok(standing(stands, &decision)),
        Begin::Busy => return settle_other(registers, cell, log, current.ok_or_else(busy)?, &decision, parked).await,
        Begin::Resume => current.ok_or_else(busy)?,
        Begin::Decide => {
            let record = ScopedTerminalRecord {
                pool: Pool::new(log.db.pool.as_str()), name: name.to_owned(), record: TerminalRecord::Deciding(decision.clone()),
                retain_until: None,
            };
            match registers.shared().terminals().put_terminal(cell, db, current.as_ref().map(|current| &current.tag), &record).await? {
                PutOutcome::Applied(tag) => Tagged { value: record, tag },
                PutOutcome::Conflict => return Err(busy()),
            }
        }
    };
    let at = Lsn(decision.expected.position);
    match seal(registers, cell, log, &decision).await? {
        Answer::Sealed { end } if end == at => {
            settle_sealed(registers, cell, log, &deciding, &decision, parked).await?;
            Ok(TerminalReply::Sealed(decision))
        }
        Answer::HeadMoved { position } => refuse(registers, cell, db, &deciding, TerminalRefusal::HeadMoved { position: position.0 }).await,
        Answer::Ended => refuse(registers, cell, db, &deciding, TerminalRefusal::Ended).await,
        Answer::Gone => refuse(registers, cell, db, &deciding, TerminalRefusal::Gone).await,
        Answer::Sealed { .. } | Answer::Terminal { .. } | Answer::Redecide { .. } => Err(Anomaly::fault("rtdb/terminal-register",
            "The head's decision or cut disagrees with the terminal register")),
    }
}

async fn settle_other(
    registers: &Registers, cell: &Cell, log: &DatabaseLog, deciding: Tagged<ScopedTerminalRecord>, asked: &TerminalDecision,
    parked: Option<&WriterSeal>,
) -> Result<TerminalReply> {
    let TerminalRecord::Deciding(other) = &deciding.value.record else { return Err(busy()) };
    let head = log.head().await.map_err(rtdb_log::log_error)?;
    let at = Lsn(other.expected.position);
    match replayed(other, &head.value) {
        Some(Answer::Sealed { end }) if end == at => {
            settle_sealed(registers, cell, log, &deciding, other, parked).await?;
            Ok(standing(other.clone(), asked))
        }
        _ => Err(busy()),
    }
}

/// Publishes the decision after keeping its evidence. At cut zero, the log is empty.
async fn settle_sealed(
    registers: &Registers, cell: &Cell, log: &DatabaseLog, deciding: &Tagged<ScopedTerminalRecord>,
    decision: &TerminalDecision, parked: Option<&WriterSeal>,
) -> Result<()> {
    let TerminalRecord::Deciding(ordered) = &deciding.value.record else { return Err(undecided()); };
    if ordered != decision { return Err(undecided()); }
    let decision = ordered;
    let at = Lsn(decision.expected.position);
    if at != Lsn(0) && !keep_seal(registers, cell, log, decision, parked).await? {
        return Err(Anomaly::from_code(
            rtdb_value::error::Code::new(TERMINAL_UNSEALED, rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::TerminalUnsealed)),
            "The terminal decision's cut evidence is unavailable; retry",
        ));
    }
    let retain_until = if decision.retain_for == 0 {
        None
    } else {
        // The end CAS precedes this witness, so a crash before settlement can only extend the hold.
        let upper = KeeperWitness::new(log).bounded_time().await?.upper;
        let duration = i64::try_from(std::time::Duration::from_secs(decision.retain_for).as_micros())
            .map_err(|_| retention_overflow())?;
        Some(Timestamp(upper.0.checked_add(duration).ok_or_else(retention_overflow)?))
    };
    settle(registers, cell, Db(log.database()), deciding, deciding.value.record.sealed(), retain_until).await
}

fn retention_overflow() -> Anomaly {
    Anomaly::fault("rtdb.multi/terminal-retention", "The terminal retention deadline exceeds the timestamp range")
}

pub(super) async fn terminal_evidence(
    registers: &Registers, cell: &Cell, log: &DatabaseLog, decision: &TerminalDecision,
) -> Result<Option<TerminalEvidence>> {
    let at = Lsn(decision.expected.position);
    if at == Lsn(0) { return Ok(None); }
    let kept = registers.shared().terminals().terminal_seal(cell, Db(log.database())).await?;
    if kept.as_ref().is_some_and(|kept| match kept {
        TerminalEvidence::Exact(sealed) => WriterSeal::decode(sealed).is_some_and(|writer| terminal_exact(log, decision, &writer, at)),
        TerminalEvidence::FenceBacked { writer_epoch, chain, parked } => parked
            .verify(log.db.db, *writer_epoch, at, *chain, log.verifier.as_ref())
            .is_some_and(|checkpoint| checkpoint.db.same_database(&log.db) && at < checkpoint.genesis().base),
    }) {
        return Ok(kept);
    }
    Err(Anomaly::fault("rtdb/terminal-seal", "The terminal decision's kept evidence does not verify"))
}

fn exact(writer: &WriterSeal, at: Lsn) -> bool {
    writer.seal.is_some_and(|seal|
        seal.holds(at) && seal.span_valid(writer.genesis.base) && seal.verifies_batch(&writer.genesis.header()))
}

fn terminal_exact(log: &DatabaseLog, decision: &TerminalDecision, writer: &WriterSeal, at: Lsn) -> bool {
    exact(writer, at) && (matches!(decision.cause, TerminalCause::Successor(_)) || writer.genesis.db.same_database(&log.db))
}

fn fence_only(head: &Head, at: Lsn) -> Option<&Checkpoint> {
    let checkpoint = head.checkpoint()?;
    (at != Lsn(0) && checkpoint.through == at
        && matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { genesis, .. } if at < genesis.base)).then_some(checkpoint)
}

/// Returns whether verified evidence of the settled cut is kept beside the terminal register.
async fn keep_seal(registers: &Registers, cell: &Cell, log: &DatabaseLog, decision: &TerminalDecision, parked: Option<&WriterSeal>)
    -> Result<bool>
{
    let db = Db(log.database());
    let terminals = registers.shared().terminals();
    let at = Lsn(decision.expected.position);
    let head = log.head().await.map_err(rtdb_log::log_error)?;
    if !decision.matches_head(&head.value) {
        return Err(undecided());
    }
    let check = |kept: &TerminalEvidence| match kept {
        TerminalEvidence::Exact(sealed) => WriterSeal::decode(sealed).is_some_and(|writer| terminal_exact(log, decision, &writer, at)),
        TerminalEvidence::FenceBacked { writer_epoch, chain, parked } => {
            fence_matches(log, &head, at, *writer_epoch, *chain, parked)
        }
    };
    if let Some(kept) = terminals.terminal_seal(cell, db).await? {
        return Ok(check(&kept));
    }
    let evidence = match parked.filter(|parked| terminal_exact(log, decision, parked, at)) {
        Some(parked) => parked.bytes().map(TerminalEvidence::Exact),
        None if fence_only(&head.value, at).is_some() => {
            match registers.shared().parked_seals().parked_seal(cell, db).await? {
                Some(ParkedSeal::FenceBacked(parked)) => {
                    let Head::End { chain, .. } = &head.value else { return Err(undecided()) };
                    let writer_epoch = parked.writer_epoch;
                    Some(TerminalEvidence::FenceBacked { writer_epoch, chain: *chain, parked })
                }
                _ => None,
            }
        }
        None => log.seal_holding(at).await.map_err(rtdb_log::log_error)?
            .map(|(genesis, seal)| WriterSeal { genesis, seal: Some(seal) })
            .filter(|writer| terminal_exact(log, decision, writer, at))
            .and_then(|seal| seal.bytes())
            .map(TerminalEvidence::Exact),
    };
    let Some(evidence) = evidence.filter(&check) else { return Ok(false) };
    match terminals.keep_terminal_seal(cell, db, &evidence).await? {
        PutOutcome::Applied(_) => Ok(true),
        PutOutcome::Conflict => Ok(terminals.terminal_seal(cell, db).await?.as_ref().is_some_and(check)),
    }
}

fn fence_matches(
    log: &DatabaseLog, head: &Versioned<Head>, at: Lsn, writer_epoch: u64, chain: [u8; 32],
    parked: &rtdb_log::fence_backed::FenceBacked,
) -> bool {
    let Head::End { end, chain: settled_chain, cause, .. } = &head.value else { return false };
    matches!(cause, EndCause::Terminal { last: None, .. } | EndCause::Split { .. })
        && *end == at && *settled_chain == chain && writer_epoch > 0 && writer_epoch < head.version.0
        && fence_only(&head.value, at).is_some_and(|checkpoint|
            parked.verify(log.db.db, writer_epoch, at, chain, log.verifier.as_ref()).as_ref() == Some(checkpoint))
}

async fn refuse(registers: &Registers, cell: &Cell, db: Db, deciding: &Tagged<ScopedTerminalRecord>, refusal: TerminalRefusal) -> Result<TerminalReply> {
    settle(registers, cell, db, deciding, deciding.value.record.refused(refusal), None).await?;
    Ok(TerminalReply::Refused(refusal))
}

async fn settle(
    registers: &Registers, cell: &Cell, db: Db, observed: &Tagged<ScopedTerminalRecord>,
    next: Option<TerminalRecord>, retain_until: Option<Timestamp>,
) -> Result<()> {
    let record = next.ok_or_else(|| Anomaly::fault("rtdb/terminal-register", "A terminal register settles only a decision being decided"))?;
    let next = ScopedTerminalRecord { record, retain_until, ..observed.value.clone() };
    match registers.shared().terminals().put_terminal(cell, db, Some(&observed.tag), &next).await? {
        PutOutcome::Applied(_) => Ok(()),
        // A retry of the same decision settled it first; the next request reads what it wrote.
        PutOutcome::Conflict => Ok(()),
    }
}

async fn ending(registers: &Registers, cell: &Cell, log: &DatabaseLog, decision: &TerminalDecision) -> Result<Ending> {
    let expected_end = Lsn(decision.expected.position);
    match &decision.cause {
        TerminalCause::Successor(_) => Ok(terminal::decision(expected_end, decision.memo().ok_or_else(undecided)?.encode())),
        TerminalCause::Split { children, .. } => {
            let mut successors = Vec::with_capacity(children.len());
            for (child, filter_digest) in children {
                let named = registers.shared().named_records().named(cell, *child).await?.ok_or_else(undecided)?;
                let reservation = named.value.provisioned.filter(|reservation| reservation.is_fork).ok_or_else(undecided)?;
                let pool = PoolId::new(reservation.pool.as_str()).ok_or_else(undecided)?;
                let successor = DbRef { cell: log.db.cell.clone(), pool, db: DbId(child.0.as_u128()) };
                successors.push((successor, *filter_digest));
            }
            Ok(Ending::Split { expected_end, successors })
        }
    }
}

fn refused(decision: &TerminalDecision, refusal: Refusal) -> Option<Answer> {
    match refusal {
        Refusal::EndMismatch { actual } => Some(Answer::HeadMoved { position: actual }),
        Refusal::Ended { current } | Refusal::HeadMoved { current } => {
            replayed(decision, &current.value).or(Some(Answer::Redecide { current }))
        }
        _ => None,
    }
}

/// Seals the head with the decision, re-reading the head after an unknown outcome or a head that moved while open.
async fn seal(registers: &Registers, cell: &Cell, log: &DatabaseLog, decision: &TerminalDecision) -> Result<Answer> {
    let expected_end = Lsn(decision.expected.position);
    for _ in 0..SEAL_ATTEMPTS {
        let (head, epoch) = log.head_with_epoch().await.map_err(rtdb_log::log_error)?;
        if let Some(answer) = replayed(decision, &head.value) {
            return Ok(answer);
        }
        log.check_head(&head.value).map_err(|_| rtdb_log::fence_refused())?;
        registers.shared().suspensions().admission(cell, Db(log.database())).await?.require_unsuspended(&log.db)?;
        if fence_only(&head.value, expected_end).is_some() {
            super::super::keep_parked_fence(registers, cell, log, &head, epoch).await?;
        }
        let ending = ending(registers, cell, log, decision).await?;
        let next = Next::End(ending.clone());
        match log.seal(head.version, next).await {
            Ok(sealed) => {
                let sealed = sealed.into_head();
                if ending.settled_by(&sealed.value) {
                    return Ok(Answer::Sealed { end: expected_end });
                }
                return Err(Anomaly::fault("rtdb/terminal-seal", "Logkeeper's terminal seal installed another head"));
            }
            Err(WriteError::Definite(refusal)) => match refused(decision, refusal.clone()) {
                Some(Answer::Redecide { .. }) => continue,
                Some(answer) => return Ok(answer),
                None => return Err(rtdb_log::log_error(refusal)),
            },
            Err(WriteError::Unknown(_)) => continue,
        }
    }
    Err(undecided())
}

#[cfg(test)]
mod tests {
    use std::{sync::{Arc, Mutex}, time::Duration};

    use bytes::Bytes;
    use logkeeper_contract::{
        CellId, DbRef, Digest32, FetchedRoot, Head, NoRoots, NodeId, PoolId, Record, RootBasis, RootFetch, Scope, root_digest,
    };
    use logkeeper_testkit::MemoryLog;
    use rtdb_store::directory::{registers::terminal::TerminalCut};
    use rtdb_testkit::memory_store::MemoryStore;
    use uuid::Uuid;

    use super::*;

    struct Fixture {
        registers: Registers,
        cell: Cell,
        log: DatabaseLog,
    }

    #[derive(Default)]
    struct Roots(Mutex<Option<FetchedRoot>>);

    impl RootFetch for Roots {
        fn fetch_root(&self, db: &DbRef, digest: &Digest32) -> Option<FetchedRoot> {
            self.0.lock().unwrap().as_ref().filter(|root| &root.db == db && root_digest(&root.bytes) == *digest).cloned()
        }
    }

    impl Roots {
        fn remember(&self, head: &Head) {
            let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, root, basis }) = head else { panic!("a parked root") };
            let db = head.checkpoint().unwrap().db.clone();
            *self.0.lock().unwrap() = Some(FetchedRoot { bytes: root.clone(), db, through: *through, chain: *chain, basis: basis.clone() });
        }
    }

    async fn parked() -> Fixture {
        parked_with_roots(Arc::new(NoRoots)).await
    }

    async fn parked_with_roots(roots: Arc<dyn RootFetch>) -> Fixture {
        let world = MemoryLog::world(Duration::from_millis(100));
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() };
        let handle = MemoryLog::handle(&world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), roots);
        let verifier = world.lock().unwrap().identities();
        let log = DatabaseLog::open(Arc::new(handle), verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope, Uuid::from_u128(1));
        log.heads.birth(&log.db, logkeeper_contract::Birth::empty(log.db.db, Bytes::from_static(b"root"))).await.unwrap();
        Fixture { registers: Registers::new(Arc::new(MemoryStore::default())), cell: Cell::new("cell"), log }
    }

    fn decision(successor: u128, position: u64) -> TerminalDecision {
        TerminalDecision::successor(Db(Uuid::from_u128(successor)), TerminalCut { position, time_micros: None }, [7; 32])
    }

    impl Fixture {
        fn scoped(&self, record: TerminalRecord) -> ScopedTerminalRecord {
            ScopedTerminalRecord { pool: Pool::new(self.log.db.pool.as_str()), name: "orders".into(), record, retain_until: None }
        }

        async fn ask(&self, decision: TerminalDecision, mode: TerminalMode) -> TerminalReply {
            seal_terminal(&self.registers, &self.cell, &self.log, "orders", decision, mode, None).await.unwrap()
        }
    }

    #[tokio::test]
    async fn a_refused_seal_replays_no_decision_and_an_ordered_retry_seals_and_replays_the_seal() {
        let x = parked().await;
        let moved = decision(2, 5);
        assert_eq!(x.ask(moved.clone(), TerminalMode::Order).await, TerminalReply::Refused(TerminalRefusal::HeadMoved { position: 0 }));
        assert_eq!(x.ask(moved.clone(), TerminalMode::ReplayOnly).await, TerminalReply::NoDecision, "a refused key holds no decision");
        assert!(matches!(x.log.head().await.unwrap().value, logkeeper_contract::Head::Cold(..)), "a refusal changes nothing");
        let at_head = decision(2, 0);
        assert_eq!(x.ask(at_head.clone(), TerminalMode::Order).await, TerminalReply::Sealed(at_head.clone()));
        assert_eq!(x.ask(at_head.clone(), TerminalMode::ReplayOnly).await, TerminalReply::Sealed(at_head.clone()));
        assert_eq!(x.ask(at_head.clone(), TerminalMode::Order).await, TerminalReply::Sealed(at_head.clone()), "an identical request answers again");
        assert_eq!(x.ask(decision(3, 0), TerminalMode::Order).await, TerminalReply::Terminal(at_head.clone()), "the decision stands");
    }

    #[tokio::test]
    async fn a_competing_terminal_request_recovers_a_dropped_segments_decision_only_with_exact_evidence() {
        let roots = Arc::new(Roots::default());
        let x = parked_with_roots(roots.clone()).await;
        let db = Db(x.log.database());
        let cold = x.log.head().await.unwrap();
        let (hot, writer) = x.log.heads.seal(&x.log.db, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
        let writer = writer.unwrap();
        let segment = writer.segment().clone();
        let at = writer.append(segment.genesis.base, vec![Record::plain(Bytes::from_static(b"record"), [0; 32])]).await.unwrap().end;
        let root = Bytes::from_static(b"checkpoint");
        let flushed = writer.checkpoint(at, root_digest(&root), Lsn(0)).unwrap();
        let CheckpointEvidence::Committed { batch_seal, .. } = flushed.evidence else { panic!("a writer's checkpoint") };
        let exact = WriterSeal { genesis: segment.genesis.clone(), seal: Some(batch_seal) };
        let parked = x.log.heads.seal(&x.log.db, hot.version, Next::Park {
            root, through: at, chain: batch_seal.chain, last_masking: Lsn(0),
        }).await.unwrap().into_head();
        roots.remember(&parked.value);
        let checkpoint = parked.value.checkpoint().unwrap();
        x.log.maintenance.drop_segment(&segment, checkpoint).await.unwrap();

        let original = decision(2, at.0);
        let deciding = TerminalRecord::Deciding(original.clone());
        let terminals = x.registers.shared().terminals();
        assert!(matches!(terminals.put_terminal(&x.cell, db, None, &x.scoped(deciding.clone())).await.unwrap(), PutOutcome::Applied(_)));
        assert_eq!(seal(&x.registers, &x.cell, &x.log, &original).await.unwrap(), Answer::Sealed { end: at });
        assert!(x.log.seal_holding(at).await.unwrap().is_none());
        let contender = decision(3, 0);

        let mut damaged = exact.clone();
        damaged.seal.as_mut().unwrap().signature.0[0] ^= 1;
        for (request, evidence) in [(original.clone(), None), (contender.clone(), None), (contender.clone(), Some(&damaged))] {
            let failure = seal_terminal(&x.registers, &x.cell, &x.log, "orders", request, TerminalMode::Order, evidence).await.unwrap_err();
            assert_eq!(failure.code, "rtdb/terminal-unsealed");
            assert_eq!(failure.category, AnomalyCategory::Unavailable);
            assert_eq!(terminals.terminal(&x.cell, db).await.unwrap().unwrap().value.record, deciding);
            assert!(terminals.terminal_seal(&x.cell, db).await.unwrap().is_none());
        }
        assert_eq!(x.ask(original.clone(), TerminalMode::ReplayOnly).await, TerminalReply::NoDecision);

        let reply = seal_terminal(&x.registers, &x.cell, &x.log, "orders", contender, TerminalMode::Order, Some(&exact)).await.unwrap();
        assert_eq!(reply, TerminalReply::Terminal(original.clone()));
        assert_eq!(terminal_evidence(&x.registers, &x.cell, &x.log, &original).await.unwrap(),
            Some(TerminalEvidence::Exact(exact.bytes().unwrap())));
        assert_eq!(terminals.terminal(&x.cell, db).await.unwrap().unwrap().value.record, TerminalRecord::Sealed(original.clone()));
    }

    #[tokio::test]
    async fn terminal_recovery_settles_an_empty_log_with_genesis_only() {
        let x = parked().await;
        let db = Db(x.log.database());
        let terminals = x.registers.shared().terminals();
        let original = decision(2, 0);
        let deciding = TerminalRecord::Deciding(original.clone());
        assert!(matches!(terminals.put_terminal(&x.cell, db, None, &x.scoped(deciding.clone())).await.unwrap(), PutOutcome::Applied(_)));
        assert_eq!(seal(&x.registers, &x.cell, &x.log, &original).await.unwrap(), Answer::Sealed { end: Lsn(0) });
        assert!(matches!(x.log.head().await.unwrap().value, Head::End { basis: RootBasis::Empty, .. }));

        assert_eq!(x.ask(decision(3, 0), TerminalMode::Recover).await, TerminalReply::Terminal(original.clone()));
        assert_eq!(x.ask(original.clone(), TerminalMode::Recover).await, TerminalReply::Sealed(original.clone()));
        assert_eq!(terminals.terminal(&x.cell, db).await.unwrap().unwrap().value.record, TerminalRecord::Sealed(original.clone()));
        assert!(terminals.terminal_seal(&x.cell, db).await.unwrap().is_none());
    }

    async fn fence_only_park() -> (Fixture, Versioned<Head>) {
        let roots = Arc::new(Roots::default());
        let x = parked_with_roots(roots.clone()).await;
        let cold = x.log.head().await.unwrap();
        let (hot, writer) = x.log.heads.seal(&x.log.db, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
        let writer = writer.unwrap();
        let segment = writer.segment().clone();
        let at = writer.append(segment.genesis.base, vec![Record::plain(Bytes::from_static(b"record"), [0; 32])]).await.unwrap().end;
        let root = Bytes::from_static(b"first checkpoint");
        let checkpoint = writer.checkpoint(at, root_digest(&root), Lsn(0)).unwrap();
        let parked = x.log.heads.seal(&x.log.db, hot.version, Next::Park { root, through: at, chain: checkpoint.chain, last_masking: Lsn(0) })
            .await.unwrap().into_head();
        roots.remember(&parked.value);
        x.log.maintenance.drop_segment(&segment, parked.value.checkpoint().unwrap()).await.unwrap();

        let continued = x.log.heads.seal(&x.log.db, parked.version, Next::Hot { checkpoint: None }).await.unwrap().into_head();
        let empty = continued.value.segment().unwrap();
        assert_eq!(empty.genesis.predecessor_end(), at);
        let certificate = x.log.maintenance.fence(&empty).await.unwrap();
        let (end, chain) = rtdb_log::fenced_end(x.log.verifier.as_ref(), &empty, certificate).unwrap();
        assert_eq!(end, at);
        let parked = x.log.heads.seal(&x.log.db, continued.version, Next::Park {
            root: Bytes::from_static(b"empty continuation checkpoint"), through: at, chain, last_masking: Lsn(0),
        }).await.unwrap().into_head();
        roots.remember(&parked.value);
        let checkpoint = parked.value.checkpoint().unwrap();
        assert!(matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. }));
        assert!(x.log.seal_holding(at).await.unwrap().is_none());

        (x, parked)
    }

    #[tokio::test]
    async fn a_fence_only_terminal_decision_keeps_the_parked_checkpoint_for_every_replay() {
        for recover in [None, Some(false), Some(true)] {
            let (x, parked) = fence_only_park().await;
            let db = Db(x.log.database());
            let checkpoint = parked.value.checkpoint().unwrap();
            let at = checkpoint.through;
            let original = decision(2, at.0);
            let terminals = x.registers.shared().terminals();
            if recover.is_some() {
                assert!(matches!(terminals.put_terminal(&x.cell, db, None, &x.scoped(TerminalRecord::Deciding(original.clone()))).await.unwrap(), PutOutcome::Applied(_)));
                assert_eq!(seal(&x.registers, &x.cell, &x.log, &original).await.unwrap(), Answer::Sealed { end: at });
            }
            if recover == Some(true) {
                assert_eq!(x.ask(decision(3, at.0), TerminalMode::Order).await, TerminalReply::Terminal(original.clone()));
            } else {
                assert_eq!(x.ask(original.clone(), TerminalMode::Order).await, TerminalReply::Sealed(original.clone()));
            }
            let kept = terminal_evidence(&x.registers, &x.cell, &x.log, &original).await.unwrap().unwrap();
            let TerminalEvidence::FenceBacked { writer_epoch, chain, parked: fenced } = &kept else { panic!("a fence-backed terminal") };
            assert_eq!(fenced.checkpoint, checkpoint.bytes());
            assert_eq!(fenced.verify(x.log.db.db, *writer_epoch, at, *chain, x.log.verifier.as_ref()).as_ref(), Some(checkpoint));
            assert_eq!(terminals.terminal(&x.cell, db).await.unwrap().unwrap().value.record, TerminalRecord::Sealed(original.clone()));
            terminals.drop_terminal(&x.cell, db).await.unwrap().unwrap();
            assert_eq!(x.ask(original.clone(), TerminalMode::ReplayOnly).await, TerminalReply::Sealed(original.clone()));
            assert_eq!(terminal_evidence(&x.registers, &x.cell, &x.log, &original).await.unwrap(), Some(kept));
        }
    }

    #[tokio::test]
    async fn a_split_at_a_fence_only_cut_replays_the_verified_fence_and_requires_a_later_drop_for_disposal() {
        use rtdb_log::restorable_floor::RestorableFloor;
        use rtdb_store::directory::{Pool, registers::{named::{NamedRecord, Provisioned}}};
        use crate::registers::{retry::RetryId, route::Tier};
        use rtdb_store::directory::registers::named::TenantAccess;

        let (x, parked) = fence_only_park().await;
        let checkpoint = parked.value.checkpoint().unwrap();
        let db = Db(x.log.database());
        let child = Db(Uuid::from_u128(2));
        let decision = TerminalDecision {
            cause: TerminalCause::Split {
                children: vec![(child, [5; 32])],
                source: Some(rtdb_store::directory::registers::terminal::TerminalSource {
                    database: db, cut: TerminalCut { position: checkpoint.through.0, time_micros: Some(50) },
                }),
            },
            expected: TerminalCut { position: checkpoint.through.0, time_micros: Some(50) },
            capture_digest: [7; 32],
            retain_for: 86_400,
        };
        let named = NamedRecord {
            provisioned: Some(Provisioned {
                owner: RetryId::new("tenant", &[2; 16]), request: "fork".into(),
                pool: Pool::new("pool"), tier: Tier::Standard, access: TenantAccess::Hidden, is_fork: true,
            }),
            ..NamedRecord::new(child.to_string())
        };
        x.registers.shared().named_records().create_named(&x.cell, child, &named).await.unwrap();

        let floor_at_seal = RestorableFloor::from_head(&parked).unwrap();
        assert_eq!(x.ask(decision.clone(), TerminalMode::Order).await, TerminalReply::Sealed(decision.clone()));
        let observed = x.log.observe_head().await.unwrap();
        let candidate = RestorableFloor { position: checkpoint.through.0, time_micros: Some(50) };
        assert!(matches!(x.log.raise_restorable_floor(observed, candidate).await, Err(WriteError::Definite(Refusal::Ended { .. }))));
        let ended = x.log.head().await.unwrap();
        assert_eq!(RestorableFloor::from_head(&ended).unwrap(), floor_at_seal);
        let ended = ended.value;
        assert!(decision.matches_head(&ended));
        let evidence = terminal_evidence(&x.registers, &x.cell, &x.log, &decision).await.unwrap().unwrap();
        let TerminalEvidence::FenceBacked { writer_epoch, chain, parked: fenced } = &evidence else {
            panic!("a split at a fence-only cut has FenceBacked evidence");
        };
        assert_eq!(fenced.verify(x.log.db.db, *writer_epoch, checkpoint.through, *chain, x.log.verifier.as_ref()).as_ref(), Some(checkpoint));
        assert!(rtdb_store::directory::log_ended::LogEnded::read(x.registers.shared(), &x.cell, db.0, &ended).await.is_err());
        let terminals = x.registers.shared().terminals();
        let retain_until = terminals.terminal(&x.cell, db).await.unwrap().unwrap().value.retain_until.unwrap();
        terminals.drop_terminal(&x.cell, db).await.unwrap().unwrap();
        assert_eq!(x.ask(decision.clone(), TerminalMode::ReplayOnly).await, TerminalReply::Sealed(decision.clone()));
        assert_eq!(terminal_evidence(&x.registers, &x.cell, &x.log, &decision).await.unwrap(), Some(evidence));
        let drop = rtdb_store::directory::log_ended::LogEnded::read(x.registers.shared(), &x.cell, db.0, &ended).await.unwrap();
        assert_eq!(drop.retain_until(), Some(retain_until));
    }

    #[tokio::test]
    async fn a_terminal_decision_refuses_a_tampered_or_mismatched_parked_checkpoint() {
        use rtdb_log::fence_backed::FenceBacked;

        let (x, parked) = fence_only_park().await;
        let checkpoint = parked.value.checkpoint().unwrap();
        let at = checkpoint.through;
        let chain = checkpoint.chain;
        let epoch = parked.version.0;
        let original = decision(2, at.0);
        assert_eq!(seal(&x.registers, &x.cell, &x.log, &original).await.unwrap(), Answer::Sealed { end: at });
        let ended = x.log.head().await.unwrap();
        let backed = |writer_epoch, checkpoint: &Checkpoint| FenceBacked { writer_epoch, checkpoint: checkpoint.bytes() };
        let mut tampered = checkpoint.clone();
        let CheckpointEvidence::Sealed { fence_certificate, .. } = &mut tampered.evidence else { panic!("a fenced checkpoint") };
        fence_certificate.replies[0].signature.signature[0] ^= 1;
        let mut foreign = checkpoint.clone();
        foreign.db.db = logkeeper_contract::DbId(99);
        let mut wrong_cut = checkpoint.clone();
        wrong_cut.through = Lsn(at.0 + 1);
        let mut wrong_chain = checkpoint.clone();
        wrong_chain.chain[0] ^= 1;
        for candidate in [backed(epoch, &tampered), backed(epoch, &foreign), backed(epoch + 1, checkpoint),
            backed(epoch, &wrong_cut), backed(epoch, &wrong_chain)] {
            assert!(!fence_matches(&x.log, &ended, at, epoch, chain, &candidate));
        }
        assert!(fence_matches(&x.log, &ended, at, epoch, chain, &backed(epoch, checkpoint)));
    }

    #[tokio::test]
    async fn a_terminal_recovery_refuses_fence_evidence_absent_from_the_parked_register() {
        let (x, parked) = fence_only_park().await;
        let db = Db(x.log.database());
        let at = parked.value.recorded();
        let original = decision(2, at.0);
        let deciding = TerminalRecord::Deciding(original.clone());
        let terminals = x.registers.shared().terminals();
        assert!(matches!(terminals.put_terminal(&x.cell, db, None, &x.scoped(deciding.clone())).await.unwrap(), PutOutcome::Applied(_)));
        x.log.heads.seal(&x.log.db, parked.version, Next::End(terminal::decision(at, original.memo().unwrap().encode()))).await.unwrap();

        let refusal = seal_terminal(&x.registers, &x.cell, &x.log, "orders", original.clone(), TerminalMode::Order, None).await.unwrap_err();
        assert_eq!((refusal.code.as_str(), refusal.category), (TERMINAL_UNSEALED, AnomalyCategory::Unavailable));
        assert_eq!(terminals.terminal(&x.cell, db).await.unwrap().unwrap().value.record, deciding);
        assert!(terminals.terminal_seal(&x.cell, db).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_replay_after_the_sealed_database_is_dropped_answers_the_seal() {
        let x = parked().await;
        let sealed = decision(2, 0);
        assert_eq!(x.ask(sealed.clone(), TerminalMode::Order).await, TerminalReply::Sealed(sealed.clone()));
        x.registers.shared().terminals().drop_terminal(&x.cell, Db(x.log.database())).await.unwrap().expect("a sealed decision drops");
        assert_eq!(x.ask(sealed.clone(), TerminalMode::ReplayOnly).await, TerminalReply::Sealed(sealed.clone()));
        let head = x.log.head().await.unwrap();
        assert!(rtdb_store::directory::log_ended::LogEnded::read(x.registers.shared(), &x.cell, x.log.database(), &head.value).await.is_ok(),
            "a sealed database is disposed after its drop");
    }

    #[tokio::test]
    async fn a_terminally_sealed_database_that_was_never_dropped_is_never_disposed() {
        let x = parked().await;
        let sealed = decision(2, 0);
        assert_eq!(x.ask(sealed.clone(), TerminalMode::Order).await, TerminalReply::Sealed(sealed.clone()));
        let head = x.log.head().await.unwrap();
        assert_eq!(rtdb_store::directory::log_ended::LogEnded::read(x.registers.shared(), &x.cell, x.log.database(), &head.value).await.unwrap_err().code,
            rtdb_store::directory::log_ended::NOT_ENDED);
    }
}
