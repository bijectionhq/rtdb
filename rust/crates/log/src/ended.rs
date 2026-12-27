//! The witnesses collection takes that a database's log has ended: in a drop, for its disposal, or in a declared loss
//! that names a successor, for the release of its roots.

use logkeeper_contract::{EndCause, Head, Lsn, ReadResult, Refusal, SealedCut, Versioned};
use rtdb_domain::placement::DbRef;
use rtdb_store::register::{Cell, Db};

use crate::head_annex::HeadAnnex;
use crate::lost_end::LostEnd;
use crate::succession::{SplitChild, Succession, Successor};
use crate::terminal::SPLIT_MEMO;
use crate::terminal_memo::TerminalMemo;
use crate::terminal_register::TerminalDropped;
use crate::unborn::RetireUnborn;
use rtdb_frame_evidence::{ended::EndedIssuer, unborn::UnbornFenceReceipt};
use rtdb_effects::plan::{MayStop, drive};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod drop_read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tail_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_w41_step;

pub use drop_read::EndKind;
use drop_read::{Dropped, EndCut, HeadShown, NotDropped, Recorded, Shown, TerminalDrop};
use ended_w41_step::{End, Heirs, end_of, memo_of};

/// The code of a disposal witness asked of a head that is not a drop's `End`.
pub const NOT_ENDED: &str = "rtdb.multi/not-ended";

/// How a database's log ended. Logkeeper tells a closing seal from a declared loss, and the annex of the same write names the
/// databases that continue the history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeadEnd {
    /// The database was dropped.
    Dropped,
    /// A `seal_terminal` decision ended it in favour of one successor. The database stays readable until its own drop.
    Decided(TerminalMemo),
    Split { children: Vec<SplitChild> },
    /// Its keepers lost the segment above the durable point.
    Lost { successor: Option<Successor> },
}

/// How `head` ended, and `None` for a log that goes on. Nothing else tells one end from another.
///
/// Refuses [`Refusal::Corrupted`] where the cause and the annex disagree, so a split or a loss whose annex is damaged or
/// absent never reads as a drop.
pub fn head_end(head: &Versioned<Head>) -> ReadResult<Option<HeadEnd>> {
    Ok(ReadEnd::of(head)?.map(|read| read.end))
}

/// An ended head, with what its annex adds.
pub(crate) struct ReadEnd {
    pub(crate) end: HeadEnd,
    pub(crate) cut: SealedCut,
    /// The masking frontier that the closing write knew.
    pub(crate) last_masking: Lsn,
}

impl ReadEnd {
    pub(crate) fn of(head: &Versioned<Head>) -> ReadResult<Option<Self>> {
        let Head::Ended { cut, cause } = &head.value else { return Ok(None) };
        let HeadAnnex { last_masking, succession, .. } = HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?;
        let memo = match cause {
            EndCause::Closed { memo, .. } => Some((memo, memo_of(memo.len(), memo.as_ref() == SPLIT_MEMO))),
            EndCause::Lost { .. } => None,
        };
        let end = match end_of(memo, heirs(succession)).ok_or(Refusal::Corrupted)? {
            End::Dropped => HeadEnd::Dropped,
            End::Decided(memo) => HeadEnd::Decided(TerminalMemo::decode(memo).ok_or(Refusal::Corrupted)?),
            End::Split(children) => HeadEnd::Split { children },
            End::Lost(successor) => HeadEnd::Lost { successor },
        };
        Ok(Some(Self { end, cut: *cut, last_masking }))
    }
}

fn heirs(succession: Option<Succession>) -> Heirs<Vec<SplitChild>, Option<Successor>> {
    match succession {
        None => Heirs::Nobody,
        Some(Succession::Split { children }) => Heirs::Children(children),
        Some(Succession::Lost { successor }) => Heirs::Successor(successor),
    }
}

/// What a database's drop shows: its head, and for a database a `seal_terminal` decision ended, the `Dropped` its terminal
/// register records. A decision's head alone witnesses no drop.
#[derive(Clone, Copy, Debug)]
pub enum EndWitness<'a> {
    /// A drop's head: the terminal seal with an empty memo.
    Drop(&'a Versioned<Head>),
    /// A `seal_terminal` decision's head, and the drop of that decision its terminal register records.
    Terminal { head: &'a Versioned<Head>, dropped: &'a TerminalDropped },
}

/// Passive: a checked drop end, an unborn retirement fence, or a fork that ended before its first record.
///
/// ```compile_fail
/// let ended = rtdb_log::ended::LogEnded { db: uuid::Uuid::nil(), end: logkeeper_contract::Lsn(0),
///     kind: rtdb_log::ended::EndKind::Dropped, retain_until: None };
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogEnded {
    issuer: EndedIssuer,
    end: Lsn,
    kind: EndKind,
    retain_until: Option<Timestamp>,
    /// First generation opened in this pass, through the immutable terminal cut.
    certified_from: Option<Lsn>,
    /// The checked End's masking frontier: no later record masks an older cut.
    last_masking: Lsn,
}

impl MayStop<Anomaly> for TerminalDrop {}

impl From<LogEnded> for EndedIssuer {
    fn from(ended: LogEnded) -> Self { ended.issuer }
}

impl LogEnded {
    /// The witness of `db`'s drop, from `witness`. Refuses [`NOT_ENDED`] for any head other than a drop's or a dropped
    /// decision's: a pool move's database lives on, a declared loss's successor forks from its roots, and a decision
    /// whose database was not dropped stays readable. A head whose last segment or checkpoint is another database's is
    /// refused too. A head with neither names no database, so its caller answers for that one. A head whose cause and annex
    /// disagree is refused as damaged.
    pub fn checked(db: Uuid, witness: EndWitness<'_>) -> Result<Self> {
        let (head, record) = match witness {
            EndWitness::Drop(head) => (head, None),
            EndWitness::Terminal { head, dropped } => (head, Some(recorded(dropped, head))),
        };
        Self::dropped(db, &head.value, drop_read::judged(shown(db, head)?, record))
    }

    /// [`LogEnded::checked`] on `head`, `db`'s head as read from its log, reading its terminal register in the same check
    /// when the head is a `seal_terminal` decision's.
    pub async fn read(registers: &rtdb_store::register::RegisterStore, cell: &Cell, db: Uuid, head: &Versioned<Head>) -> Result<Self> {
        let recorded_drop = |TerminalDrop { database }| async move {
            let dropped = crate::terminal_register::TerminalRegisters::new(&registers).terminal_dropped(cell, Db(Uuid::from_u128(database))).await?;
            Ok::<_, Anomaly>(dropped.map(|dropped| recorded(&dropped, head)))
        };
        Self::dropped(db, &head.value, drive(drop_read::begin(db.as_u128(), shown(db, head)?), recorded_drop).await?)
    }

    fn dropped(db: Uuid, head: &Head, judged: std::result::Result<Dropped<Timestamp>, NotDropped>) -> Result<Self> {
        let Dropped { cut, retain_until } = judged.map_err(|_: NotDropped| not_ended(db))?;
        let issuer = EndedIssuer::from_head(db, head).ok_or_else(|| not_ended(db))?;
        Ok(Self { issuer, end: Lsn(cut.end), last_masking: Lsn(cut.last_masking), kind: EndKind::Dropped, certified_from: None, retain_until })
    }

    pub fn db(self) -> Uuid { self.issuer.database() }

    pub fn retired_unborn(request: &RetireUnborn, receipt: &UnbornFenceReceipt) -> Result<Self> {
        let db = request.child.db;
        if *receipt != request.clone().receipt() { return Err(not_ended(db)); }
        Ok(Self { issuer: EndedIssuer::from_unborn(receipt), end: Lsn(0), last_masking: Lsn(0), kind: EndKind::Unborn, certified_from: None, retain_until: None })
    }

    /// Constructs an unborn disposal witness from an authenticated head-slot [`UnbornFenceReceipt`]
    /// observed on `db`'s head register in the same cell and database.
    pub fn from_unborn_receipt(db: &DbRef, receipt: &UnbornFenceReceipt) -> Result<Self> {
        if !receipt.child.same_database(db) { return Err(not_ended(db.db)); }
        Ok(Self { issuer: EndedIssuer::from_unborn(receipt), end: Lsn(0), last_masking: Lsn(0), kind: EndKind::Unborn, certified_from: None, retain_until: None })
    }

    /// The witness of a fork child that was dropped before its first record. Its own log then ends where it was born.
    pub fn unsealed_fork(db: Uuid, head: &Versioned<Head>) -> Result<Self> {
        let ended = Self::checked(db, EndWitness::Drop(head))?;
        if ended.end != Lsn(0) { return Err(not_ended(db)); }
        Ok(Self { kind: EndKind::UnsealedFork, ..ended })
    }

    /// Open every batch of the selected last segment without executing any frame.
    /// No earlier segment or catalog publication is certified by this walk.
    pub async fn certify_held_tail(
        mut self, log: &crate::DatabaseLog, head: &Versioned<Head>, held: &logkeeper_contract::BatchSeal,
    ) -> Result<Self> {
        let invalid = || crate::log_error(Refusal::InvalidBasis);
        if !tail_step::basis(
            self.db() == log.database(), self.kind == EndKind::Dropped, self.end.0, held.last.0, log.holds_pool(head),
        ) || !head.value.matches_held_terminal(&log.log_ref(), held)
            || log.head().await.map_err(crate::log_error)? != *head
        {
            return Err(invalid());
        }
        log.check_head(&head.value).map_err(crate::log_error)?;
        let Head::Ended { cause: EndCause::Closed { last: Some(last), .. }, .. } = &head.value
            else { return Err(invalid()); };
        let segment = logkeeper_contract::SegmentRef::new((**last).clone());
        let mut through = last.predecessor_end();
        let mut chain = logkeeper_contract::chain_base(segment.id);
        while let Some(position) = tail_step::next_position(through.0, self.end.0) {
            let at = Lsn(position);
            let batch = log.retained_frame_batch(&segment, at, Some(self.end)).await?
                .into_option_or_loss()?.ok_or_else(|| crate::log_error(Refusal::Busy))?;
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
fn shown(db: Uuid, head: &Versioned<Head>) -> Result<HeadShown> {
    let shown = match ReadEnd::of(head).map_err(crate::log_error)? {
        None => Shown::Neither,
        Some(ReadEnd { end, cut, last_masking }) => {
            let cut = EndCut { end: cut.through.0, last_masking: last_masking.0 };
            match end {
                HeadEnd::Dropped => drop_read::terminal(0, cut),
                HeadEnd::Decided(memo) => drop_read::terminal(memo.encode().bytes().len(), cut),
                HeadEnd::Split { .. } => Shown::Split { cut },
                HeadEnd::Lost { .. } => Shown::Neither,
            }
        }
    };
    Ok(HeadShown { own: names_no_other(db, &head.value), shown })
}

/// The drop on record, compared with the decision that ended `head`.
fn recorded(dropped: &TerminalDropped, head: &Versioned<Head>) -> Recorded<Timestamp> {
    Recorded { this_head: dropped.decision().matches_head(head), retain_until: dropped.retain_until() }
}

/// Whether every database that an ended `head` names as its own is `db`.
fn names_no_other(db: Uuid, head: &Head) -> bool {
    let Head::Ended { cause, .. } = head else { return true };
    let last = match cause {
        EndCause::Closed { last: Some(last), .. } => Some(last.log_ref.log.0),
        EndCause::Closed { last: None, .. } | EndCause::Lost { .. } => None,
    };
    drop_read::names_only(db.as_u128(), last, head.checkpoint().map(|checkpoint| checkpoint.log_ref.log.0))
}

fn not_ended(db: Uuid) -> Anomaly {
    Anomaly::from_code(crate::errors::NOT_ENDED, format!("{db} has not ended in a drop, so it is not disposed"))
}

/// Heads as the register holds them, for the tests of this crate.
#[cfg(test)]
pub(crate) mod fixtures {
    use bytes::Bytes;
    use logkeeper_contract::{DurablePoint, FenceCertificate, HeadVersion, LossCertificate, LossEvidence, Signer};

    use super::*;
    use crate::{head_annex::Control, scoped_head::EvidenceDigest};

    pub(crate) fn head(value: Head, annex: Bytes) -> Versioned<Head> {
        Versioned { value, version: HeadVersion(5), annex, owner: crate::log_address::group_id(&crate::memory::named("cell", "pool").pool) }
    }

    /// An annex of an end that names `succession`.
    pub(crate) fn annex(succession: Option<Succession>) -> Bytes {
        let control = Some(Control::Terminal { digest: EvidenceDigest::stored([8; 32]) });
        HeadAnnex { control, last_masking: Lsn(2), succession, ..HeadAnnex::default() }.encode().unwrap()
    }

    pub(crate) fn open() -> Versioned<Head> {
        head(Head::open(crate::seal_pack::tests::test_genesis(&Signer::from_seed(&[7; 32]), Lsn(1))), Bytes::new())
    }

    pub(crate) fn sealed(cut: SealedCut, proof: DurablePoint) -> Versioned<Head> { head(Head::Sealed { cut, proof }, Bytes::new()) }

    pub(crate) fn cut(through: u64) -> SealedCut { SealedCut { through: Lsn(through), ..SealedCut::empty([1; 32]) } }

    pub(crate) fn closed_cause(memo: &[u8]) -> EndCause {
        EndCause::Closed { proof: DurablePoint::Empty, last: None, held: None, memo: Bytes::copy_from_slice(memo) }
    }

    /// A closing seal at 3 without successors.
    pub(crate) fn closed(memo: &[u8]) -> Versioned<Head> { closed_at(3, memo) }

    pub(crate) fn closed_at(through: u64, memo: &[u8]) -> Versioned<Head> {
        head(Head::Ended { cut: cut(through), cause: closed_cause(memo) }, annex(None))
    }

    pub(crate) fn successor(db: u128) -> Successor {
        Successor { pool: crate::memory::named("cell", "pool").pool, db: Uuid::from_u128(db) }
    }

    /// The end of a split at `through` into `children`, each with its own filter.
    pub(crate) fn split_at(through: u64, children: &[(u128, [u8; 32])]) -> Versioned<Head> {
        let children = children.iter().map(|(db, filter)| SplitChild { successor: successor(*db), filter: *filter }).collect();
        head(Head::Ended { cut: cut(through), cause: closed_cause(SPLIT_MEMO) }, annex(Some(Succession::Split { children })))
    }

    pub(crate) fn split(children: &[u128]) -> Versioned<Head> {
        split_at(3, &children.iter().map(|db| (*db, [5; 32])).collect::<Vec<_>>())
    }

    /// A declared loss of `segment` that ends at `durable`.
    pub(crate) fn loss_cause(durable: DurablePoint, segment: &logkeeper_contract::SegmentGenesis) -> EndCause {
        EndCause::Lost {
            durable,
            certificate: LossCertificate {
                segment: segment.id(), round: 4, members: segment.members.clone(),
                evidence: LossEvidence {
                    keepers: segment.members.iter().map(|member| member.keeper).collect(), statement: Bytes::from_static(b"operator attestation"),
                },
                fences: FenceCertificate { replies: Vec::new() },
            },
        }
    }

    pub(crate) fn lost_at(durable: DurablePoint, segment: &logkeeper_contract::SegmentGenesis, successor: Option<u128>) -> Versioned<Head> {
        let cut = match durable.checkpoint() {
            Some(checkpoint) => SealedCut {
                through: checkpoint.through, chain: checkpoint.chain, opaque_root_digest: checkpoint.opaque_root_digest,
            },
            None => SealedCut::empty([1; 32]),
        };
        let succession = Succession::Lost { successor: successor.map(self::successor) };
        head(Head::Ended { cut, cause: loss_cause(durable, segment) }, annex(Some(succession)))
    }

    /// A database lost empty.
    pub(crate) fn lost(successor: Option<u128>) -> Versioned<Head> {
        lost_at(DurablePoint::Empty, &crate::seal_pack::tests::test_genesis(&Signer::from_seed(&[1; 32]), Lsn(1)), successor)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_store::register::{CasOutcome, Expected};
    use rtdb_value::coord::TerminalCut;
    use crate::terminal_register::{ScopedTerminalRecord, TerminalDecision, TerminalRecord, TerminalRegisters, fixture_decisions};

    use super::fixtures::{annex, closed, closed_at, closed_cause, cut, head, lost, open, sealed, split, successor};
    use super::*;

    fn decision() -> TerminalDecision {
        TerminalDecision::successor(Db(Uuid::from_u128(9)), TerminalCut { position: 3, time_micros: Some(30) }, [7; 32])
    }

    fn decided_head() -> Versioned<Head> { closed(decision().memo().unwrap().encode().bytes()) }

    #[test]
    fn the_annex_of_the_closing_write_tells_how_a_log_ended() {
        assert_eq!(head_end(&open()), Ok(None));
        assert_eq!(head_end(&sealed(cut(3), logkeeper_contract::DurablePoint::Empty)), Ok(None));
        assert_eq!(head_end(&closed(b"")), Ok(Some(HeadEnd::Dropped)));
        assert_eq!(head_end(&decided_head()), Ok(decision().memo().map(HeadEnd::Decided)));
        assert_eq!(head_end(&lost(None)), Ok(Some(HeadEnd::Lost { successor: None })));
        assert_eq!(head_end(&lost(Some(2))), Ok(Some(HeadEnd::Lost { successor: Some(successor(2)) })));
        let Ok(Some(HeadEnd::Split { children })) = head_end(&split(&[2, 3])) else { panic!("a split names its children") };
        assert_eq!(children.iter().map(|child| child.successor.clone()).collect::<Vec<_>>(), [successor(2), successor(3)]);
    }

    /// A head that says less than its writer stated never releases a database as if it was dropped.
    #[test]
    fn an_end_whose_cause_and_annex_disagree_is_damaged() {
        let bare = |of: &Versioned<Head>| head(of.value.clone(), Bytes::new());
        let with = |of: &Versioned<Head>, from: &Versioned<Head>| head(of.value.clone(), from.annex.clone());
        let mut torn = split(&[2, 3]);
        torn.annex = torn.annex.slice(..torn.annex.len() - 1);
        for damaged in [
            bare(&split(&[2, 3])), bare(&lost(None)), bare(&lost(Some(2))), torn,
            with(&closed(b""), &split(&[2, 3])), with(&closed(b""), &lost(Some(2))), with(&decided_head(), &split(&[2, 3])),
            with(&lost(Some(2)), &split(&[2, 3])), with(&split(&[2, 3]), &lost(Some(2))), closed(b"other memo"),
        ] {
            assert_eq!(head_end(&damaged), Err(Refusal::Corrupted), "{damaged:?}");
            assert!(LogEnded::checked(Uuid::from_u128(1), EndWitness::Drop(&damaged)).is_err());
        }
    }

    #[test]
    fn an_unborn_end_requires_the_expected_retirement_receipt() {
        use logkeeper_contract::FeedKey;

        let db = Uuid::from_u128(1);
        let request = RetireUnborn {
            child: crate::memory::named("cell", "pool").db(db),
            feed_key: FeedKey::new(b"reserved".to_vec()).unwrap(),
            reservation: [1; 32],
            decision: [2; 32],
        };
        let receipt = request.clone().receipt();
        let ended = LogEnded::retired_unborn(&request, &receipt).unwrap();
        assert_eq!((ended.db(), ended.end(), ended.kind()), (db, Lsn(0), EndKind::Unborn));
        let from_receipt = LogEnded::from_unborn_receipt(&request.child, &receipt).unwrap();
        assert_eq!(from_receipt, ended);
        let other_db = crate::memory::named("cell", "pool").db(Uuid::from_u128(2));
        assert_eq!(LogEnded::from_unborn_receipt(&other_db, &receipt).unwrap_err().code.name, NOT_ENDED);
        let other_cell = crate::memory::named("other", "pool").db(db);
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
        let ended = LogEnded::checked(db, EndWitness::Drop(&closed(b""))).unwrap();
        assert_eq!((ended.db(), ended.end(), ended.last_masking()), (db, Lsn(3), Lsn(2)));
        for head in [sealed(cut(3), logkeeper_contract::DurablePoint::Empty), lost(Some(2)), lost(None), split(&[2, 3]), decided_head()] {
            assert_eq!(LogEnded::checked(db, EndWitness::Drop(&head)).unwrap_err().code.name, NOT_ENDED, "{head:?}");
        }
    }

    #[test]
    fn a_fork_that_wrote_a_record_is_no_unsealed_one() {
        let db = Uuid::from_u128(1);
        assert_eq!(LogEnded::unsealed_fork(db, &closed_at(0, b"")).unwrap().kind(), EndKind::UnsealedFork);
        assert_eq!(LogEnded::unsealed_fork(db, &closed_at(1, b"")).unwrap_err().code.name, NOT_ENDED);
    }

    #[test]
    fn a_drop_of_another_database_witnesses_no_disposal() {
        let genesis = crate::seal_pack::tests::test_genesis(&logkeeper_contract::Signer::from_seed(&[7; 32]), Lsn(1));
        let owner = crate::log_address::database_id(genesis.log_ref.log);
        let EndCause::Closed { proof, held, memo, .. } = closed_cause(b"") else { unreachable!() };
        let cause = EndCause::Closed { proof, last: Some(Box::new(genesis)), held, memo };
        let head = head(Head::Ended { cut: cut(3), cause }, annex(None));
        assert_eq!(LogEnded::checked(owner, EndWitness::Drop(&head)).unwrap().db(), owner);
        let other = Uuid::from_u128(owner.as_u128() + 1);
        assert_eq!(LogEnded::checked(other, EndWitness::Drop(&head)).unwrap_err().code.name, NOT_ENDED);
    }

    #[tokio::test]
    async fn a_terminally_sealed_database_is_disposed_only_after_its_drop() {
        let registers = rtdb_store::register::RegisterStore::in_memory();
        let cell = Cell::new("cell");
        let db = Uuid::from_u128(1);
        let head = decided_head();
        let key = TerminalRegisters::terminal_key(&cell, Db(db)).unwrap();
        assert_eq!(LogEnded::read(&registers, &cell, db, &head).await.unwrap_err().code.name, NOT_ENDED, "no register");
        let sealed = ScopedTerminalRecord {
            pool: rtdb_store::register::Pool::new("p"), name: "orders".into(), record: TerminalRecord::Sealed(decision()), retain_until: None,
        };
        let CasOutcome::Applied(tag) = fixture_decisions(&registers).create(&key, &sealed).await.unwrap() else {
            panic!("the terminal record fixture must be vacant");
        };
        assert_eq!(LogEnded::read(&registers, &cell, db, &head).await.unwrap_err().code.name, NOT_ENDED, "sealed, never dropped");
        let dropped = ScopedTerminalRecord { record: TerminalRecord::Dropped(decision()), ..sealed };
        assert!(matches!(fixture_decisions(&registers).cas(Expected::held(&tag), &dropped).await.unwrap(), CasOutcome::Applied(_)));
        let dropped = crate::terminal_register::TerminalRegisters::new(&registers).terminal_dropped(&cell, Db(db)).await.unwrap().unwrap();
        assert_eq!(LogEnded::read(&registers, &cell, db, &head).await.unwrap().end(), Lsn(3));
        assert_eq!(LogEnded::checked(db, EndWitness::Terminal { head: &head, dropped: &dropped }).unwrap().end(), Lsn(3));
        let other = closed(TerminalMemo { successor: Uuid::from_u128(10), capture_digest: [7; 32] }.encode().bytes());
        assert_eq!(LogEnded::checked(db, EndWitness::Terminal { head: &other, dropped: &dropped }).unwrap_err().code.name, NOT_ENDED,
            "a drop of one decision witnesses no other");
        assert_eq!(LogEnded::read(&registers, &cell, db, &other).await.unwrap_err().code.name, NOT_ENDED);
        let drop_head = closed(b"");
        assert_eq!(LogEnded::checked(db, EndWitness::Terminal { head: &drop_head, dropped: &dropped }).unwrap_err().code.name, NOT_ENDED);
    }
}
