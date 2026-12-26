//! The witnesses collection takes that a database's log has ended: in a drop, for its disposal, or in a declared loss
//! that names a successor, for the release of its roots.

use logkeeper_contract::{EndCause, Head, Lsn, RetireUnborn, RootBasis, UnbornFenceReceipt};
use rtdb_store::register::{Cell, Db};

use crate::{lost_end::LostEnd, terminal_register::{Registers, TerminalDropped}};
use rtdb_effects::plan::{MayStop, drive};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod drop_read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tail_step;

pub use drop_read::EndKind;
use drop_read::{Dropped, EndCut, HeadShown, NotDropped, Recorded, Shown, TerminalDrop};

/// The code of a disposal witness asked of a head that is not a drop's `End`.
pub const NOT_ENDED: &str = "rtdb.multi/not-ended";

/// What a database's drop shows: its head, and for a database a `seal_terminal` decision ended, the `Dropped` its terminal
/// register records. A decision's head alone witnesses no drop.
#[derive(Clone, Copy, Debug)]
pub enum EndWitness<'a> {
    /// A drop's head: the terminal seal with an empty memo.
    Drop(&'a Head),
    /// A `seal_terminal` decision's head, and the drop of that decision its terminal register records.
    Terminal { head: &'a Head, dropped: &'a TerminalDropped },
}

/// Passive: a checked drop end, an unborn retirement fence, or a fork ended at its inherited cut before sealing birth.
///
/// ```compile_fail
/// let ended = rtdb_log::ended::LogEnded { db: uuid::Uuid::nil(), end: logkeeper_contract::Lsn(0),
///     kind: rtdb_log::ended::EndKind::Dropped, retain_until: None };
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogEnded {
    db: Uuid,
    end: Lsn,
    kind: EndKind,
    retain_until: Option<Timestamp>,
    /// First generation opened in this pass, through the immutable terminal cut.
    certified_from: Option<Lsn>,
    /// The checked End's masking frontier: no later record masks an older cut.
    last_masking: Lsn,
}

impl MayStop<Anomaly> for TerminalDrop {}

impl LogEnded {
    /// The witness of `db`'s drop, from `witness`. Refuses [`NOT_ENDED`] for any head other than a drop's or a dropped
    /// decision's: a pool move's database lives on, a declared loss's successor forks from its roots, and a decision
    /// whose database was not dropped stays readable. A head whose last segment or checkpoint is another database's is
    /// refused too. A head with neither names no database, so its caller answers for that one.
    pub fn checked(db: Uuid, witness: EndWitness<'_>) -> Result<Self> {
        let (head, record) = match witness {
            EndWitness::Drop(head) => (head, None),
            EndWitness::Terminal { head, dropped } => (head, Some(recorded(dropped, head))),
        };
        Self::dropped(db, drop_read::judged(shown(db, head), record))
    }

    /// [`LogEnded::checked`] on `head`, `db`'s head as read from its log, reading its terminal register in the same check
    /// when the head is a `seal_terminal` decision's.
    pub async fn read(registers: &Registers, cell: &Cell, db: Uuid, head: &Head) -> Result<Self> {
        let recorded_drop = |TerminalDrop { database }| async move {
            let dropped = registers.terminals().terminal_dropped(cell, Db(Uuid::from_u128(database))).await?;
            Ok::<_, Anomaly>(dropped.map(|dropped| recorded(&dropped, head)))
        };
        Self::dropped(db, drive(drop_read::begin(db.as_u128(), shown(db, head)), recorded_drop).await?)
    }

    fn dropped(db: Uuid, judged: std::result::Result<Dropped<Timestamp>, NotDropped>) -> Result<Self> {
        let Dropped { cut, retain_until } = judged.map_err(|_: NotDropped| not_ended(db))?;
        Ok(Self { db, end: Lsn(cut.end), last_masking: Lsn(cut.last_masking), kind: EndKind::Dropped, certified_from: None, retain_until })
    }

    pub fn db(self) -> Uuid { self.db }

    pub fn retired_unborn(request: &RetireUnborn, receipt: &UnbornFenceReceipt) -> Result<Self> {
        let db = crate::log_address::database(&request.child);
        if *receipt != request.receipt() { return Err(not_ended(db)); }
        Ok(Self { db, end: Lsn(0), last_masking: Lsn(0), kind: EndKind::Unborn, certified_from: None, retain_until: None })
    }

    /// Constructs an unborn disposal witness from an authenticated head-slot [`UnbornFenceReceipt`]
    /// observed on `db`'s head register in the same cell and database.
    pub fn from_unborn_receipt(db: &logkeeper_contract::DbRef, receipt: &UnbornFenceReceipt) -> Result<Self> {
        let id = crate::log_address::database(db);
        if !receipt.child.same_database(db) { return Err(not_ended(id)); }
        Ok(Self { db: id, end: Lsn(0), last_masking: Lsn(0), kind: EndKind::Unborn, certified_from: None, retain_until: None })
    }

    pub fn unsealed_fork(db: Uuid, head: &Head, inherited: Lsn) -> Result<Self> {
        let ended = Self::checked(db, EndWitness::Drop(head))?;
        if ended.end != inherited { return Err(not_ended(db)); }
        Ok(Self { kind: EndKind::UnsealedFork, ..ended })
    }

    /// Open every batch of the selected last segment without executing any frame.
    /// No earlier segment or catalog publication is certified by this walk.
    pub async fn certify_held_tail(
        mut self, log: &crate::DatabaseLog, head: &logkeeper_contract::Versioned<Head>, held: &logkeeper_contract::BatchSeal,
    ) -> Result<Self> {
        let invalid = || crate::log_error(logkeeper_contract::Refusal::InvalidBasis);
        if !tail_step::basis(
            self.db == log.database(), self.kind == EndKind::Dropped, self.end.0, held.last.0, head.pool == log.db.pool,
        ) || !head.value.matches_held_terminal(&log.db, held)
            || log.head().await.map_err(crate::log_error)? != *head
        {
            return Err(invalid());
        }
        log.check_head(&head.value).map_err(crate::log_error)?;
        let Head::End { cause: EndCause::Terminal { last: Some(last), .. }, .. } = &head.value
            else { return Err(invalid()); };
        let segment = logkeeper_contract::SegmentRef::new((**last).clone());
        let mut through = last.predecessor_end();
        let mut chain = logkeeper_contract::chain_base(segment.id);
        while let Some(position) = tail_step::next_position(through.0, self.end.0) {
            let at = Lsn(position);
            let batch = log.retained_frame_batch(&segment, at, Some(self.end)).await?
                .into_option_or_loss()?.ok_or_else(|| crate::log_error(logkeeper_contract::Refusal::Busy))?;
            let seal = batch.witness().seal.ok_or_else(invalid)?;
            let linked = batch.witness().genesis == segment.genesis && seal.previous == chain;
            if !tail_step::extends(through.0, self.end.0, seal.previous_last.0, seal.last.0, linked, seal.reseals(held)) {
                return Err(invalid());
            }
            if !tail_step::full_span(through.0, seal.last.0, batch.frames().len()) { return Err(invalid()); }
            for (offset, frame) in batch.frames().iter().enumerate() {
                let point = tail_step::frame_at(through.0, seal.last.0, offset).ok_or_else(invalid)?;
                frame.verify(batch.witness(), Lsn(point))?;
            }
            (through, chain) = (seal.last, seal.chain);
        }
        if !tail_step::complete(through.0, self.end.0, chain == held.chain) { return Err(invalid()); }
        self.certified_from = Some(last.base);
        Ok(self)
    }

    pub fn certified_from(self) -> Option<Lsn> { self.certified_from }

    pub fn kind(self) -> EndKind { self.kind }

    pub fn end(self) -> Lsn { self.end }

    pub fn retain_until(self) -> Option<Timestamp> { self.retain_until }

    pub fn last_masking(self) -> Lsn { self.last_masking }
}

/// Either witness that a database's log ended for good, on which the erase resolutions it owes are recorded.
#[derive(Clone, Copy, Debug)]
pub enum Ended {
    Dropped(LogEnded),
    Lost(LostEnd),
}

impl Ended {
    pub fn db(self) -> Uuid {
        match self {
            Self::Dropped(ended) => ended.db(),
            Self::Lost(lost) => lost.db(),
        }
    }
}

impl From<LogEnded> for Ended {
    fn from(ended: LogEnded) -> Self { Self::Dropped(ended) }
}

impl From<LostEnd> for Ended {
    fn from(lost: LostEnd) -> Self { Self::Lost(lost) }
}

/// What `head` shows of a drop of `db`.
fn shown(db: Uuid, head: &Head) -> HeadShown {
    let shown = match head {
        Head::End { end, last_masking, cause, .. } => {
            let cut = EndCut { end: end.0, last_masking: last_masking.0 };
            match cause {
                EndCause::Terminal { memo, .. } => drop_read::terminal(memo.len(), cut),
                EndCause::Split { .. } => Shown::Split { cut },
                EndCause::Lost { .. } => Shown::Neither,
            }
        }
        Head::Hot { .. } | Head::Cold(_) => Shown::Neither,
    };
    HeadShown { own: names_no_other(db, head), shown }
}

/// The drop on record, compared with the decision that ended `head`.
fn recorded(dropped: &TerminalDropped, head: &Head) -> Recorded<Timestamp> {
    Recorded { this_head: dropped.decision().matches_head(head), retain_until: dropped.retain_until() }
}

/// Whether every database that an ended `head` names as its own is `db`.
fn names_no_other(db: Uuid, head: &Head) -> bool {
    let Head::End { basis, cause, .. } = head else { return true };
    let last = match cause {
        EndCause::Terminal { last: Some(last), .. } => Some(&last.db),
        _ => None,
    };
    let checkpoint = match basis {
        RootBasis::Checkpoint(checkpoint) => Some(&checkpoint.db),
        _ => None,
    };
    let named = |db| crate::log_address::database(db).as_u128();
    drop_read::names_only(db.as_u128(), last.map(named), checkpoint.map(named))
}

fn not_ended(db: Uuid) -> Anomaly {
    Anomaly::from_code(crate::errors::NOT_ENDED, format!("{db} has not ended in a drop, so it is not disposed"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use logkeeper_contract::DbId;
    use rtdb_store::register::{CasOutcome, Expected};
    use rtdb_value::coord::TerminalCut;
    use crate::terminal_register::{ScopedTerminalRecord, TerminalDecision, TerminalRecord, TerminalRegisters, cas_at};

    use crate::terminal_memo::TerminalMemo;
    use super::*;

    fn end(cause: EndCause) -> Head {
        Head::End { end: Lsn(3), root: Some(Bytes::new()), chain: [0; 32], basis: RootBasis::Empty, cause, last_masking: Lsn(0) }
    }

    fn terminal(memo: Bytes) -> EndCause {
        EndCause::Terminal { last: None, held: None, memo }
    }

    fn decision() -> TerminalDecision {
        TerminalDecision::successor(Db(Uuid::from_u128(9)), TerminalCut { position: 3, time_micros: Some(30) }, [7; 32])
    }

    fn decided_head() -> Head {
        let memo = decision().memo().unwrap();
        end(terminal(memo.encode().bytes().clone()))
    }

    #[test]
    fn an_unborn_end_requires_the_expected_retirement_receipt() {
        use logkeeper_contract::{CellId, DbRef, FeedKey};

        let db = Uuid::from_u128(1);
        let request = RetireUnborn {
            child: DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool"), db: DbId(db.as_u128()) },
            feed_key: FeedKey::new(b"reserved".to_vec()).unwrap(),
            reservation: [1; 32],
            decision: [2; 32],
        };
        let receipt = request.receipt();
        let ended = LogEnded::retired_unborn(&request, &receipt).unwrap();
        assert_eq!((ended.db(), ended.end(), ended.kind()), (db, Lsn(0), EndKind::Unborn));
        let from_receipt = LogEnded::from_unborn_receipt(&request.child, &receipt).unwrap();
        assert_eq!(from_receipt, ended);
        let other_db = DbRef { db: DbId(Uuid::from_u128(2).as_u128()), ..request.child.clone() };
        assert_eq!(LogEnded::from_unborn_receipt(&other_db, &receipt).unwrap_err().code.name, NOT_ENDED);
        let other_cell = DbRef { cell: CellId::new("other").unwrap(), ..request.child.clone() };
        assert_eq!(LogEnded::from_unborn_receipt(&other_cell, &receipt).unwrap_err().code.name, NOT_ENDED);

        let other_feed = RetireUnborn { feed_key: FeedKey::new(b"other".to_vec()).unwrap(), ..request.clone() };
        let decoded = UnbornFenceReceipt::decode(&other_feed.receipt().bytes()).unwrap();
        assert_eq!(LogEnded::retired_unborn(&request, &decoded).unwrap_err().code.name, NOT_ENDED);
    }

    #[test]
    fn a_foreign_head_precedes_a_missing_or_mismatched_drop_record() {
        let cut = EndCut { end: 9, last_masking: 7 };
        let decided = HeadShown { own: true, shown: drop_read::terminal(1, cut) };
        let foreign = HeadShown { own: false, ..decided };
        let wrong = || Some(Recorded { this_head: false, retain_until: Some(12u64) });
        assert!(matches!(drop_read::judged::<u64>(foreign, None), Err(NotDropped::OtherDatabase)));
        assert!(matches!(drop_read::judged(foreign, wrong()), Err(NotDropped::OtherDatabase)));
        assert!(matches!(drop_read::judged::<u64>(decided, None), Err(NotDropped::NotRecorded)));
        assert!(matches!(drop_read::judged(decided, wrong()), Err(NotDropped::OtherDecision)));
        let plain = HeadShown { own: true, shown: drop_read::terminal(0, cut) };
        assert!(matches!(drop_read::judged::<u64>(plain, None),
            Ok(Dropped { cut: EndCut { end: 9, last_masking: 7 }, retain_until: None })));
        let live = HeadShown { own: true, shown: Shown::Neither };
        assert!(matches!(drop_read::judged(live, wrong()), Err(NotDropped::NoDropEnd)));
    }

    #[test]
    fn only_a_drops_end_witnesses_a_disposal() {
        let db = Uuid::from_u128(1);
        let dropped = end(terminal(Bytes::new()));
        assert_eq!(LogEnded::checked(db, EndWitness::Drop(&dropped)).map(|ended| (ended.db(), ended.end())).unwrap(), (db, Lsn(3)));
        assert_eq!(LogEnded::unsealed_fork(db, &dropped, Lsn(3)).unwrap().kind(), EndKind::UnsealedFork);
        assert_eq!(LogEnded::unsealed_fork(db, &dropped, Lsn(2)).unwrap_err().code.name, NOT_ENDED);
        assert_eq!(LogEnded::unsealed_fork(db, &dropped, Lsn(4)).unwrap_err().code.name, NOT_ENDED);
        let cold = Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: Lsn(3), chain: [0; 32], last_masking: Lsn(0) }, root: Bytes::new(), basis: RootBasis::Empty });
        let other = (logkeeper_testkit::test_pool("other"), DbId(db.as_u128()));
        let lost = end(EndCause::Lost { successor: Some(other) });
        for head in [cold, lost, end(EndCause::Lost { successor: None }), decided_head()] {
            assert_eq!(LogEnded::checked(db, EndWitness::Drop(&head)).unwrap_err().code.name, NOT_ENDED, "{head:?}");
        }
    }

    #[test]
    fn a_drop_of_another_database_witnesses_no_disposal() {
        let genesis = crate::seal_pack::tests::test_genesis(&logkeeper_contract::Signer::from_seed(&[7; 32]), Lsn(1));
        let owner = crate::log_address::database(&genesis.db);
        let head = end(EndCause::Terminal { last: Some(Box::new(genesis)), held: None, memo: Bytes::new() });
        assert_eq!(LogEnded::checked(owner, EndWitness::Drop(&head)).unwrap().db(), owner);
        let other = Uuid::from_u128(owner.as_u128() + 1);
        assert_eq!(LogEnded::checked(other, EndWitness::Drop(&head)).unwrap_err().code.name, NOT_ENDED);
    }

    #[tokio::test]
    async fn a_terminally_sealed_database_is_disposed_only_after_its_drop() {
        let registers = Registers::in_memory();
        let cell = Cell::new("cell");
        let db = Uuid::from_u128(1);
        let head = decided_head();
        let key = TerminalRegisters::terminal_key(&cell, Db(db)).unwrap();
        assert_eq!(LogEnded::read(&registers, &cell, db, &head).await.unwrap_err().code.name, NOT_ENDED, "no register");
        let sealed = ScopedTerminalRecord {
            pool: rtdb_store::register::Pool::new("p"), name: "orders".into(), record: TerminalRecord::Sealed(decision()), retain_until: None,
        };
        let CasOutcome::Applied(tag) = cas_at(registers.objects(), Expected::at(&key, None).unwrap(), &sealed, 6).await.unwrap() else {
            panic!("the terminal record fixture must be vacant");
        };
        assert_eq!(LogEnded::read(&registers, &cell, db, &head).await.unwrap_err().code.name, NOT_ENDED, "sealed, never dropped");
        let dropped = ScopedTerminalRecord { record: TerminalRecord::Dropped(decision()), ..sealed };
        assert!(matches!(cas_at(registers.objects(), Expected::held(&tag), &dropped, 6).await.unwrap(), CasOutcome::Applied(_)));
        let dropped = registers.terminals().terminal_dropped(&cell, Db(db)).await.unwrap().unwrap();
        assert_eq!(LogEnded::read(&registers, &cell, db, &head).await.unwrap().end(), Lsn(3));
        assert_eq!(LogEnded::checked(db, EndWitness::Terminal { head: &head, dropped: &dropped }).unwrap().end(), Lsn(3));
        let other = end(terminal(TerminalMemo { successor: Uuid::from_u128(10), capture_digest: [7; 32] }.encode().bytes().clone()));
        assert_eq!(LogEnded::checked(db, EndWitness::Terminal { head: &other, dropped: &dropped }).unwrap_err().code.name, NOT_ENDED,
            "a drop of one decision witnesses no other");
        assert_eq!(LogEnded::read(&registers, &cell, db, &other).await.unwrap_err().code.name, NOT_ENDED);
        let drop_head = end(terminal(Bytes::new()));
        assert_eq!(LogEnded::checked(db, EndWitness::Terminal { head: &drop_head, dropped: &dropped }).unwrap_err().code.name, NOT_ENDED);
    }
}
