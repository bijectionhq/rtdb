//! TERM-v1 `seal_terminal` serving: the decision is kept under `terminal/<cell>/<db>` and carried out on Logkeeper's
//! head as `Ending::Terminal` with the decision's memo.
//!
//! The control plane checks what only it knows before it asks: the expected head's recorded time, and that the successor
//! is a direct fork of the database at the expected cut.

use logkeeper_contract::{Checkpoint, CheckpointEvidence, EndCause, Head, Lsn, Next, Versioned, WriteError};
use rtdb_store::directory::{
    Cell, Db, Put, Registers, Tagged,
    registers::{
        parked_seal::ParkedSeal,
        terminal::{Begin, TerminalDecision, TerminalEvidence, TerminalRecord, TerminalRefusal},
    },
};
use rtdb_log::{
    DatabaseLog,
    terminal::{self, Answer},
};
use rtdb_types::terminal_memo::TerminalMemo;
use rtdb_types::{Anomaly, AnomalyCategory, Result, TERMINAL_UNSEALED};

use rtdb_types::writer_seal::WriterSeal;

/// How many times a decision re-reads a head that moved under its seal before it answers unavailable.
const SEAL_ATTEMPTS: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TerminalMode {
    Order,
    ReplayOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TerminalReply {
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
/// the writer's seal of the batch holding the cut of the parked or ended head the caller observed.
pub(super) async fn seal_terminal(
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
        Begin::Busy => return settle_other(registers, cell, log, current.ok_or_else(busy)?, parked).await,
        Begin::Resume => current.ok_or_else(busy)?,
        Begin::Decide => {
            let record = TerminalRecord::Deciding(decision);
            match registers.terminals().put_terminal(cell, db, current.as_ref().map(|current| &current.tag), &record).await? {
                Put::Applied(tag) => Tagged { value: record, tag },
                Put::Conflict => return Err(busy()),
            }
        }
    };
    let at = Lsn(decision.expected.position);
    match seal(registers, cell, log, &memo(&decision), at).await? {
        Answer::Sealed { end } if end == at => {
            settle_sealed(registers, cell, log, &deciding, &decision, parked).await?;
            Ok(TerminalReply::Sealed(decision))
        }
        Answer::HeadMoved { position } => refuse(registers, cell, db, &deciding, TerminalRefusal::HeadMoved { position: position.0 }).await,
        Answer::Gone => refuse(registers, cell, db, &deciding, TerminalRefusal::Gone).await,
        Answer::Sealed { .. } | Answer::Terminal { .. } | Answer::Redecide { .. } => Err(Anomaly::fault("rtdb/terminal-register",
            "The head's decision or cut disagrees with the terminal register")),
    }
}

async fn settle_other(
    registers: &Registers, cell: &Cell, log: &DatabaseLog, deciding: Tagged<TerminalRecord>, parked: Option<&WriterSeal>,
) -> Result<TerminalReply> {
    let TerminalRecord::Deciding(other) = deciding.value else { return Err(busy()) };
    let head = log.head().await.map_err(rtdb_log::log_error)?;
    let at = Lsn(other.expected.position);
    match terminal::replayed(&memo(&other), at, &head.value) {
        Some(Answer::Sealed { end }) if end == at => {
            settle_sealed(registers, cell, log, &deciding, &other, parked).await?;
            Ok(TerminalReply::Terminal(other))
        }
        _ => Err(busy()),
    }
}

/// Publishes the decision after keeping its evidence. At cut zero, the log is empty.
async fn settle_sealed(
    registers: &Registers, cell: &Cell, log: &DatabaseLog, deciding: &Tagged<TerminalRecord>,
    decision: &TerminalDecision, parked: Option<&WriterSeal>,
) -> Result<()> {
    let at = Lsn(decision.expected.position);
    if at != Lsn(0) && !keep_seal(registers, cell, log, decision, parked).await? {
        return Err(Anomaly::new(AnomalyCategory::Unavailable, TERMINAL_UNSEALED,
            "The terminal decision's cut evidence is unavailable; retry"));
    }
    settle(registers, cell, Db(log.database()), deciding, deciding.value.sealed()).await
}

pub(super) async fn terminal_evidence(
    registers: &Registers, cell: &Cell, log: &DatabaseLog, decision: &TerminalDecision,
) -> Result<Option<TerminalEvidence>> {
    let at = Lsn(decision.expected.position);
    if at == Lsn(0) { return Ok(None); }
    let kept = registers.terminals().terminal_seal(cell, Db(log.database())).await?;
    if kept.as_ref().is_some_and(|kept| match kept {
        TerminalEvidence::Exact(sealed) => WriterSeal::decode(sealed).is_some_and(|writer| exact(&writer, at)),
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
    let terminals = registers.terminals();
    let at = Lsn(decision.expected.position);
    let head = log.head().await.map_err(rtdb_log::log_error)?;
    if !matches!(terminal::replayed(&memo(decision), at, &head.value), Some(Answer::Sealed { end }) if end == at) {
        return Err(undecided());
    }
    let check = |kept: &TerminalEvidence| match kept {
        TerminalEvidence::Exact(sealed) => WriterSeal::decode(sealed).is_some_and(|writer| exact(&writer, at)),
        TerminalEvidence::FenceBacked { writer_epoch, chain, parked } => {
            fence_matches(log, &head, at, *writer_epoch, *chain, parked)
        }
    };
    if let Some(kept) = terminals.terminal_seal(cell, db).await? {
        return Ok(check(&kept));
    }
    let evidence = match parked.filter(|parked| exact(parked, at)) {
        Some(parked) => parked.bytes().map(TerminalEvidence::Exact),
        None if fence_only(&head.value, at).is_some() => {
            match registers.parked_seals().parked_seal(cell, db).await? {
                Some(ParkedSeal::FenceBacked(parked)) => {
                    let Head::End { chain, .. } = &head.value else { return Err(undecided()) };
                    // The Cold-to-End CAS advances the parked epoch by one.
                    let writer_epoch = head.version.0.checked_sub(1).ok_or_else(undecided)?;
                    Some(TerminalEvidence::FenceBacked { writer_epoch, chain: *chain, parked })
                }
                _ => None,
            }
        }
        None => log.seal_holding(at).await.map_err(rtdb_log::log_error)?
            .map(|(genesis, seal)| WriterSeal { genesis, seal: Some(seal) })
            .filter(|writer| exact(writer, at))
            .and_then(|seal| seal.bytes())
            .map(TerminalEvidence::Exact),
    };
    let Some(evidence) = evidence.filter(&check) else { return Ok(false) };
    match terminals.keep_terminal_seal(cell, db, &evidence).await? {
        Put::Applied(_) => Ok(true),
        Put::Conflict => Ok(terminals.terminal_seal(cell, db).await?.as_ref().is_some_and(check)),
    }
}

fn fence_matches(
    log: &DatabaseLog, head: &Versioned<Head>, at: Lsn, writer_epoch: u64, chain: [u8; 32],
    parked: &rtdb_types::fence_backed::FenceBacked,
) -> bool {
    let Head::End { end, chain: settled_chain, cause: EndCause::Terminal { last: None, .. }, .. } = &head.value else { return false };
    *end == at && *settled_chain == chain && head.version.0.checked_sub(1) == Some(writer_epoch)
        && fence_only(&head.value, at).is_some_and(|checkpoint|
            parked.verify(log.db.db, writer_epoch, at, chain, log.verifier.as_ref()).as_ref() == Some(checkpoint))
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
async fn seal(registers: &Registers, cell: &Cell, log: &DatabaseLog, memo: &TerminalMemo, expected_end: Lsn) -> Result<Answer> {
    for _ in 0..SEAL_ATTEMPTS {
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        if let Some(answer) = terminal::replayed(memo, expected_end, &head.value) {
            return Ok(answer);
        }
        log.check_head(&head.value).map_err(|_| rtdb_log::fence_refused())?;
        registers.suspensions().admission(cell, Db(log.database())).await?.require_unsuspended(&log.db)?;
        if fence_only(&head.value, expected_end).is_some() {
            super::super::keep_parked_fence(registers, cell, log, &head).await?;
        }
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
    use std::{sync::{Arc, Mutex}, time::Duration};

    use bytes::Bytes;
    use logkeeper_contract::{
        CellId, DbRef, Digest32, FetchedRoot, Head, NoRoots, NodeId, PoolId, Record, RootBasis, RootFetch, Scope, root_digest,
    };
    use logkeeper_testkit::MemoryLog;
    use rtdb_store::directory::{FileStore, registers::terminal::TerminalCut};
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
            let Head::Cold { root, through, chain, basis, .. } = head else { panic!("a parked root") };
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
    async fn a_competing_terminal_request_recovers_a_dropped_segments_decision_only_with_exact_evidence() {
        let roots = Arc::new(Roots::default());
        let x = parked_with_roots(roots.clone()).await;
        let db = Db(x.log.database());
        let cold = x.log.head().await.unwrap();
        let (hot, writer) = x.log.heads.seal(&x.log.db, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
        let writer = writer.unwrap();
        let segment = writer.segment().clone();
        let at = writer.append(segment.genesis.base, vec![Record::plain(Bytes::from_static(b"record"))]).await.unwrap().end;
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
        let deciding = TerminalRecord::Deciding(original);
        let terminals = x.registers.terminals();
        assert!(matches!(terminals.put_terminal(&x.cell, db, None, &deciding).await.unwrap(), Put::Applied(_)));
        assert_eq!(seal(&x.registers, &x.cell, &x.log, &memo(&original), at).await.unwrap(), Answer::Sealed { end: at });
        assert!(x.log.seal_holding(at).await.unwrap().is_none());
        let contender = decision(3, 0);

        let mut damaged = exact.clone();
        damaged.seal.as_mut().unwrap().signature.0[0] ^= 1;
        for (request, evidence) in [(original, None), (contender, None), (contender, Some(&damaged))] {
            let failure = seal_terminal(&x.registers, &x.cell, &x.log, request, TerminalMode::Order, evidence).await.unwrap_err();
            assert_eq!(failure.code, "rtdb/terminal-unsealed");
            assert_eq!(failure.category, AnomalyCategory::Unavailable);
            assert_eq!(terminals.terminal(&x.cell, db).await.unwrap().unwrap().value, deciding);
            assert!(terminals.terminal_seal(&x.cell, db).await.unwrap().is_none());
        }
        assert_eq!(x.ask(original, TerminalMode::ReplayOnly).await, TerminalReply::NoDecision);

        let reply = seal_terminal(&x.registers, &x.cell, &x.log, contender, TerminalMode::Order, Some(&exact)).await.unwrap();
        assert_eq!(reply, TerminalReply::Terminal(original));
        assert_eq!(terminal_evidence(&x.registers, &x.cell, &x.log, &original).await.unwrap(),
            Some(TerminalEvidence::Exact(exact.bytes().unwrap())));
        assert_eq!(terminals.terminal(&x.cell, db).await.unwrap().unwrap().value, TerminalRecord::Sealed(original));
    }

    #[tokio::test]
    async fn terminal_recovery_settles_an_empty_log_with_genesis_only() {
        let x = parked().await;
        let db = Db(x.log.database());
        let terminals = x.registers.terminals();
        let original = decision(2, 0);
        let deciding = TerminalRecord::Deciding(original);
        assert!(matches!(terminals.put_terminal(&x.cell, db, None, &deciding).await.unwrap(), Put::Applied(_)));
        assert_eq!(seal(&x.registers, &x.cell, &x.log, &memo(&original), Lsn(0)).await.unwrap(), Answer::Sealed { end: Lsn(0) });
        assert!(matches!(x.log.head().await.unwrap().value, Head::End { basis: RootBasis::Empty, .. }));

        assert_eq!(x.ask(decision(3, 0), TerminalMode::Order).await, TerminalReply::Terminal(original));
        assert_eq!(x.ask(original, TerminalMode::Order).await, TerminalReply::Sealed(original));
        assert_eq!(terminals.terminal(&x.cell, db).await.unwrap().unwrap().value, TerminalRecord::Sealed(original));
        assert!(terminals.terminal_seal(&x.cell, db).await.unwrap().is_none());
    }

    async fn fence_only_park() -> (Fixture, Versioned<Head>) {
        let roots = Arc::new(Roots::default());
        let x = parked_with_roots(roots.clone()).await;
        let cold = x.log.head().await.unwrap();
        let (hot, writer) = x.log.heads.seal(&x.log.db, cold.version, Next::Hot { checkpoint: None }).await.unwrap().into_parts();
        let writer = writer.unwrap();
        let segment = writer.segment().clone();
        let at = writer.append(segment.genesis.base, vec![Record::plain(Bytes::from_static(b"record"))]).await.unwrap().end;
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
            let terminals = x.registers.terminals();
            if recover.is_some() {
                assert!(matches!(terminals.put_terminal(&x.cell, db, None, &TerminalRecord::Deciding(original)).await.unwrap(), Put::Applied(_)));
                assert_eq!(seal(&x.registers, &x.cell, &x.log, &memo(&original), at).await.unwrap(), Answer::Sealed { end: at });
            }
            if recover == Some(true) {
                assert_eq!(x.ask(decision(3, at.0), TerminalMode::Order).await, TerminalReply::Terminal(original));
            } else {
                assert_eq!(x.ask(original, TerminalMode::Order).await, TerminalReply::Sealed(original));
            }
            let kept = terminal_evidence(&x.registers, &x.cell, &x.log, &original).await.unwrap().unwrap();
            let TerminalEvidence::FenceBacked { writer_epoch, chain, parked: fenced } = &kept else { panic!("a fence-backed terminal") };
            assert_eq!(fenced.checkpoint, checkpoint.bytes());
            assert_eq!(fenced.verify(x.log.db.db, *writer_epoch, at, *chain, x.log.verifier.as_ref()).as_ref(), Some(checkpoint));
            assert_eq!(terminals.terminal(&x.cell, db).await.unwrap().unwrap().value, TerminalRecord::Sealed(original));
            terminals.drop_terminal(&x.cell, db).await.unwrap().unwrap();
            assert_eq!(x.ask(original, TerminalMode::ReplayOnly).await, TerminalReply::Sealed(original));
            assert_eq!(terminal_evidence(&x.registers, &x.cell, &x.log, &original).await.unwrap(), Some(kept));
        }
    }

    #[tokio::test]
    async fn a_terminal_decision_refuses_a_tampered_or_mismatched_parked_checkpoint() {
        use rtdb_types::fence_backed::FenceBacked;

        let (x, parked) = fence_only_park().await;
        let checkpoint = parked.value.checkpoint().unwrap();
        let at = checkpoint.through;
        let chain = checkpoint.chain;
        let epoch = parked.version.0;
        let original = decision(2, at.0);
        assert_eq!(seal(&x.registers, &x.cell, &x.log, &memo(&original), at).await.unwrap(), Answer::Sealed { end: at });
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
        let deciding = TerminalRecord::Deciding(original);
        let terminals = x.registers.terminals();
        assert!(matches!(terminals.put_terminal(&x.cell, db, None, &deciding).await.unwrap(), Put::Applied(_)));
        x.log.heads.seal(&x.log.db, parked.version, Next::End(terminal::decision(at, memo(&original).encode()))).await.unwrap();

        let refusal = seal_terminal(&x.registers, &x.cell, &x.log, original, TerminalMode::Order, None).await.unwrap_err();
        assert_eq!((refusal.code.as_str(), refusal.category), (TERMINAL_UNSEALED, AnomalyCategory::Unavailable));
        assert_eq!(terminals.terminal(&x.cell, db).await.unwrap().unwrap().value, deciding);
        assert!(terminals.terminal_seal(&x.cell, db).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_replay_after_the_sealed_database_is_dropped_answers_the_seal() {
        let x = parked().await;
        let sealed = decision(2, 0);
        assert_eq!(x.ask(sealed, TerminalMode::Order).await, TerminalReply::Sealed(sealed));
        x.registers.terminals().drop_terminal(&x.cell, Db(x.log.database())).await.unwrap().expect("a sealed decision drops");
        assert_eq!(x.ask(sealed, TerminalMode::ReplayOnly).await, TerminalReply::Sealed(sealed));
        let head = x.log.head().await.unwrap();
        assert!(rtdb_store::directory::log_ended::LogEnded::read(&x.registers, &x.cell, x.log.database(), &head.value).await.is_ok(),
            "a sealed database is disposed after its drop");
    }

    #[tokio::test]
    async fn a_terminally_sealed_database_that_was_never_dropped_is_never_disposed() {
        let x = parked().await;
        let sealed = decision(2, 0);
        assert_eq!(x.ask(sealed, TerminalMode::Order).await, TerminalReply::Sealed(sealed));
        let head = x.log.head().await.unwrap();
        assert_eq!(rtdb_store::directory::log_ended::LogEnded::read(&x.registers, &x.cell, x.log.database(), &head.value).await.unwrap_err().code,
            rtdb_store::directory::log_ended::NOT_ENDED);
    }
}
