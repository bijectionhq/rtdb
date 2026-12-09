//! The head-register half of the node's [`HeadAuthority`](super::acts::HeadAuthority) over
//! [`PoolLog`] (Pass C §3.1, §3.2, Amendment 8).
//!
//! [`PoolHeads`] owns every act on `head/<pool>/<hh>/<db>` that needs no seated writer: reading the
//! committed [`Standing`], the versioned CAS of `Standing` in the head annex's control section, the
//! `End` seal of a parked (`Cold`) head, reading the `Live` standing a pool move carried in its
//! `End`, the retirement of an unborn fork child, and the declared-loss quiet window. The writer-bound half (seat, park of a `Hot` head,
//! restore, declared loss, births and derivation over a seated writer) composes with it in the node's
//! `HeadAuthority`.
//!
//! `Standing` is the annex's control section on a `Live` head. An `End` head is final: Logkeeper
//! carries the annex forward through the seal and refuses every later annex write, so the head's
//! own [`EndCause`] is the authority for [`Standing::Ended`] and [`standing_of`] derives the
//! [`TerminalDecision`] from it. A `seal_terminal` decision's evidence digest is the digest of the
//! create-only [`TerminalSealEvidenceRecord`](crate::records::TerminalSealEvidenceRecord) written
//! before the `End` that references it.

use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::{
    DbId, DbRef, EndCause, Ending, FeedKey, Head, HeadVersion, Lsn, Next, PoolId, Refusal, RetireUnborn,
    RetireUnbornOutcome, Sealed, Versioned, WriteError,
};
use rtdb_log::terminal_memo::TerminalMemo;
use rtdb_log::{DatabaseLog, PoolLog, log_address, log_error};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, AnomalyCategory, HEAD_MOVED, Result};

use super::acts::SealOutcome;
use crate::PoolLogs;
use crate::decide::{AfterUnknown, QuietWindow, after_unknown_seal};
use crate::records::{ControlFamily, ControlRecords, ForkDiscard};
use crate::standing::{Standing, TerminalDecision};

/// How many times a seal whose outcome is unknown is sent again from a head that did not move.
const SEAL_ATTEMPTS: usize = 3;

/// A terminal decision's evidence is still settling: its `End` names a successor whose create-only
/// evidence record is not readable yet.
pub const TERMINAL_EVIDENCE_UNSETTLED: &str = "rtdb.multi/terminal-evidence-unsettled";

/// A declared loss seals only from `Hot`, over operator evidence of a lost quorum.
pub const LOSS_EVIDENCE_REQUIRED: &str = "rtdb.multi/loss-evidence-required";

/// One committed head as the control plane reads it.
#[derive(Clone, Debug)]
pub struct Committed {
    pub head: Versioned<Head>,
    pub writer_epoch: u64,
    pub standing: Standing,
}

impl Committed {
    pub fn version(&self) -> u64 { self.head.version.0 }

    pub fn position(&self) -> u64 { self.head.value.recorded().0 }

    fn sealed(&self) -> SealOutcome {
        SealOutcome::Sealed { version: self.version(), lsn: self.position(), writer_epoch: self.writer_epoch }
    }
}

/// The committed [`Standing`] of `head`. A `Live` head answers its annex's control section; an
/// `End` head answers the decision its [`EndCause`] records. `sealed_evidence` is the digest of the
/// terminal-seal evidence record, read only for a `seal_terminal` `End`.
pub fn standing_of(head: &Versioned<Head>, sealed_evidence: Option<[u8; 32]>) -> Result<Standing> {
    let Head::End { end, cause, .. } = &head.value else {
        let control = DatabaseLog::control_annex(head).map_err(log_error)?;
        return Standing::decode(&control);
    };
    let end_position = end.0;
    let decision = match cause {
        EndCause::Moved { to: (pool, _) } => TerminalDecision::Moved { to_pool: pool.as_str().to_owned(), end_position },
        EndCause::Lost { successor: Some((_, successor)) } => {
            TerminalDecision::Lost { successor: uuid::Uuid::from_u128(successor.0), end_position }
        }
        EndCause::Lost { successor: None } => {
            return Err(Anomaly::fault("rtdb.multi/standing-state", "A declared loss ended with no successor"));
        }
        EndCause::Terminal { memo, .. } if memo.is_empty() => TerminalDecision::Dropped { end_position },
        EndCause::Terminal { memo, .. } => {
            let Some(TerminalMemo { successor, capture_digest }) = TerminalMemo::decode(memo) else {
                return Err(Anomaly::incorrect("rtdb.directory/format-unsupported", "Unknown terminal memo layout"));
            };
            let evidence_digest = sealed_evidence.ok_or_else(|| {
                Anomaly::new(AnomalyCategory::Unavailable, TERMINAL_EVIDENCE_UNSETTLED,
                    "The terminal decision's evidence is not readable yet; retry")
            })?;
            TerminalDecision::Sealed { successor, capture_digest, end_position, evidence_digest }
        }
        EndCause::Split { successors } => {
            let evidence_digest = sealed_evidence.ok_or_else(|| {
                Anomaly::new(
                    AnomalyCategory::Unavailable,
                    TERMINAL_EVIDENCE_UNSETTLED,
                    "The split terminal decision's evidence is not readable yet; retry",
                )
            })?;
            let children = successors
                .iter()
                .map(|(db, digest)| (uuid::Uuid::from_u128(db.db.0), *digest))
                .collect();
            TerminalDecision::Split { children, end_position, evidence_digest }
        }
    };
    Ok(Standing::Ended(decision))
}

/// The `End` a parked database seals for `decision` at its recorded `through`.
pub fn ending_for(db: Db, decision: &TerminalDecision, through: Lsn) -> Result<Next> {
    if decision_end(decision) != through.0 {
        return Err(head_moved(db, format!("its head recorded {}, not the decided end", through.0)));
    }
    Ok(Next::End(match decision {
        TerminalDecision::Dropped { .. } => Ending::Terminal { expected_end: through, memo: Bytes::new() },
        TerminalDecision::Sealed { successor, capture_digest, .. } => Ending::Terminal {
            expected_end: through,
            memo: TerminalMemo { successor: *successor, capture_digest: *capture_digest }.encode().into_bytes(),
        },
        TerminalDecision::Moved { to_pool, .. } => Ending::Moved {
            to: log_address::successor_ref(crate::pool_id(&Pool::new(to_pool.as_str()))?, db.0),
            checkpoint: None,
        },
        TerminalDecision::Lost { .. } => {
            return Err(Anomaly::incorrect(LOSS_EVIDENCE_REQUIRED,
                format!("{db}: a declared loss seals only a Hot head, over operator evidence of a lost quorum")));
        }
        TerminalDecision::Split { .. } => {
            return Err(Anomaly::fault("rtdb.multi/seal-terminal",
                format!("{db}: a split ending requires resolving each child's pool via PoolHeads")));
        }
    }))
}

const fn decision_end(decision: &TerminalDecision) -> u64 {
    match decision {
        TerminalDecision::Dropped { end_position }
        | TerminalDecision::Sealed { end_position, .. }
        | TerminalDecision::Split { end_position, .. }
        | TerminalDecision::Moved { end_position, .. }
        | TerminalDecision::Lost { end_position, .. } => *end_position,
    }
}

fn head_moved(db: Db, detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, HEAD_MOVED, format!("{db}'s head moved: {detail}"))
}

fn fork_conflict() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/fork-disposition", "The disposal names another fork reservation")
}

fn not_parked(db: Db) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_value::error::NOT_HELD,
        format!("{db} is not parked; its writer parks it before it ends"))
}

/// Result of retiring a reserved fork child: either the keepers fenced it unborn with a receipt,
/// or a head already exists for it (so its discard verifies the birth and ends it by drop).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RetireOutcome {
    Unborn(Vec<u8>),
    Occupied,
}

/// Passive head-register authority of one pool node (Pass C §3.2: the acting node owns head
/// authority).
pub struct PoolHeads {
    cell: Cell,
    pool: Pool,
    own: PoolLog,
    pools: Arc<dyn PoolLogs>,
    records: ControlRecords,
}

impl PoolHeads {
    pub fn new(cell: Cell, pool: Pool, own: PoolLog, pools: Arc<dyn PoolLogs>, records: ControlRecords) -> Self {
        Self { cell, pool, own, pools, records }
    }

    fn log(&self, db: Db) -> DatabaseLog { self.own.database(db.0) }

    /// `db`'s checked committed head, or `None` before its birth.
    pub async fn read(&self, db: Db) -> Result<Option<Committed>> {
        let log = self.log(db);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(log_error(error)),
        };
        rtdb_log::checked_head(&log, &observed.head.value)?;
        let standing = standing_of(&observed.head, self.sealed_evidence(db, &observed.head.value).await?)?;
        Ok(Some(Committed { head: observed.head, writer_epoch: observed.writer_epoch, standing }))
    }

    async fn sealed_evidence(&self, db: Db, head: &Head) -> Result<Option<[u8; 32]>> {
        let needs_evidence = matches!(
            head,
            Head::End { cause: EndCause::Terminal { memo, .. }, .. } if !memo.is_empty()
        ) || matches!(head, Head::End { cause: EndCause::Split { .. }, .. });
        if !needs_evidence {
            return Ok(None);
        }
        let key = ControlFamily::TerminalSealEvidence.key(self.cell.as_str(), &[&db.to_string()])?;
        Ok(self.records.terminal_evidence().read(&key).await?.map(|tagged| tagged.value.digest()))
    }

    /// `(version, position, standing)` of `db`'s committed head; an unborn database answers the
    /// default standing at version 0.
    pub async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)> {
        Ok(match self.read(db).await? {
            Some(committed) => (committed.version(), committed.position(), committed.standing),
            None => (0, 0, Standing::default()),
        })
    }

    async fn expect(&self, db: Db, expected_version: u64) -> Result<Committed> {
        let committed = self.read(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        if committed.version() != expected_version {
            return Err(head_moved(db, format!("expected version {expected_version}, found {}", committed.version())));
        }
        Ok(committed)
    }

    /// Commits `next` as `db`'s `Standing` by versioned CAS of the annex's control section on the
    /// `Live` head at `expected_version`. A head already carrying `next` answers it unchanged.
    pub async fn commit_standing(&self, db: Db, expected_version: u64, next: &Standing) -> Result<SealOutcome> {
        let committed = self.expect(db, expected_version).await?;
        if committed.standing.is_ended() {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/standing-state", format!("{db} has ended")));
        }
        if committed.standing == *next {
            return Ok(committed.sealed());
        }
        let log = self.log(db);
        match log.compare_control_annex(committed.head.clone(), next.encode()?).await {
            Ok(head) => Ok(SealOutcome::Sealed {
                version: head.version.0,
                lsn: head.value.recorded().0,
                writer_epoch: committed.writer_epoch,
            }),
            Err(WriteError::Definite(Refusal::HeadMoved { current })) => {
                Err(head_moved(db, format!("found version {}", current.version.0)))
            }
            Err(error) => {
                // An unsettled annex put is settled by re-reading the annex.
                let reread = self.read(db).await?.ok_or_else(|| rtdb_log::write_error(error.clone()))?;
                if reread.standing == *next && reread.version() > expected_version {
                    return Ok(reread.sealed());
                }
                Err(rtdb_log::write_error(error))
            }
        }
    }

    /// Seals `End` for `decision` over `db`'s parked (`Cold`) head at `expected_version`. A retry that
    /// finds the `End` this decision records answers it.
    pub async fn end_parked(&self, db: Db, expected_version: u64, decision: &TerminalDecision) -> Result<SealOutcome> {
        let committed = self.read(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        if let Standing::Ended(ended) = &committed.standing {
            return if ended == decision {
                Ok(committed.sealed())
            } else {
                Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/standing-state", format!("{db} has ended otherwise")))
            };
        }
        if committed.version() != expected_version {
            return Err(head_moved(db, format!("expected version {expected_version}, found {}", committed.version())));
        }
        if !matches!(committed.head.value, Head::Cold(..)) {
            return Err(not_parked(db));
        }
        let next = self.ending_for_decision(db, decision, committed.head.value.recorded()).await?;
        let ended = self.seal(db, committed.head.version, next).await?;
        Ok(SealOutcome::Sealed { version: ended.version.0, lsn: ended.value.recorded().0, writer_epoch: committed.writer_epoch })
    }

    async fn ending_for_decision(&self, db: Db, decision: &TerminalDecision, through: Lsn) -> Result<Next> {
        let TerminalDecision::Split { children, end_position, .. } = decision else {
            return ending_for(db, decision, through);
        };
        if *end_position != through.0 {
            return Err(head_moved(db, format!("its head recorded {}, not the decided end", through.0)));
        }
        let log = self.log(db);
        let mut successors = Vec::with_capacity(children.len());
        for (child, filter_digest) in children {
            let child_db = Db(*child);
            let named = self.records.named(&self.cell, child_db).await?.map(|tagged| tagged.value);
            let pool_name = named
                .and_then(|record| record.provisioned)
                .map(|reservation| reservation.pool)
                .unwrap_or_else(|| self.pool.clone());
            let pool = PoolId::new(pool_name.as_str()).ok_or_else(|| {
                Anomaly::fault("rtdb.multi/seal-terminal", format!("Invalid split child pool {pool_name}"))
            })?;
            let successor = DbRef { cell: log.db.cell.clone(), pool, db: DbId(child.as_u128()) };
            successors.push((successor, *filter_digest));
        }
        Ok(Next::End(Ending::Split { expected_end: through, successors }))
    }

    /// Seals `db` from `expected` to `next`. A seal Logkeeper could not settle is never answered as a
    /// refusal (API-v1 §5.3): the head is read again; a head still at `expected` is sealed again, an
    /// ending the head records is the seal landed, and any other move answers `HeadMoved`.
    async fn seal(&self, db: Db, expected: HeadVersion, next: Next) -> Result<Versioned<Head>> {
        let log = self.log(db);
        for _ in 0..SEAL_ATTEMPTS {
            match log.seal(expected, next.clone()).await {
                Ok(Sealed::Settled(head)) => return Ok(head),
                Ok(Sealed::Hot { .. }) => {
                    return Err(Anomaly::fault("rtdb.multi/seal", "An End seal installed a Hot head"));
                }
                Err(WriteError::Definite(refusal)) => return Err(log_error(refusal)),
                Err(WriteError::Unknown(unknown)) => {
                    let observed = log.observe_head().await.map_err(log_error)?;
                    rtdb_log::checked_head(&log, &observed.head.value)?;
                    let attempted = if observed.last_seal <= expected { observed.head.version } else { expected };
                    match after_unknown_seal(&next, attempted, &observed.head) {
                        AfterUnknown::Retry => {
                            tracing::debug!(target: "rtdb_multi::cell", %db, cause = ?unknown.cause,
                                "A seal's outcome was unknown and the head did not move; sealing again");
                        }
                        AfterUnknown::Landed => return Ok(observed.head),
                        AfterUnknown::Moved => return Err(head_moved(db, "another seal won")),
                    }
                }
            }
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, rtdb_log::errors::LOG_UNKNOWN.name,
            format!("{db}: the log could not settle a seal's outcome; retry")))
    }

    /// The `Live` standing `from_pool`'s head carried when a pool move ended `db` there in favour of
    /// this pool: the annex the `End` seal carried forward.
    pub async fn moved_standing(&self, db: Db, from_pool: &Pool) -> Result<Standing> {
        let log = self.pools.of(from_pool)?.database(db.0);
        let head = log.head().await.map_err(log_error)?;
        rtdb_log::checked_head(&log, &head.value)?;
        let Head::End { cause: EndCause::Moved { to }, .. } = &head.value else {
            return Err(Anomaly::incorrect("rtdb.multi/move", format!("{db} has not been moved out of {from_pool}")));
        };
        let (pool, successor) = log_address::successor(to);
        if crate::pool_of(&pool) != self.pool || successor != db.0 {
            return Err(Anomaly::incorrect("rtdb.multi/move", format!("{db} moved to {pool}, not to {}", self.pool)));
        }
        let control = DatabaseLog::control_annex(&head).map_err(log_error)?;
        let carried = Standing::decode(&control)?;
        if carried.is_ended() {
            return Err(Anomaly::fault("rtdb.multi/standing-state", "A moved head's annex carried an Ended standing"));
        }
        Ok(carried)
    }

    /// Retires `child`, a reserved fork never born, by the keepers' create-only fence keyed by its
    /// reserved feed key and `order`, answering [`RetireOutcome::Unborn`] with the fence receipt's
    /// bytes, or [`RetireOutcome::Occupied`] when `child` was already born (so its discard verifies
    /// its birth and ends it by drop).
    pub async fn retire_unborn(&self, child: Db, order: ForkDiscard, expected_feed_key: &[u8]) -> Result<RetireOutcome> {
        let named = self.records.named(&self.cell, child).await?.ok_or_else(fork_conflict)?.value;
        if named.feed_key != expected_feed_key {
            return Err(fork_conflict());
        }
        let feed_key = FeedKey::new(named.feed_key).ok_or_else(fork_conflict)?;
        let log = self.log(child);
        let retirement =
            RetireUnborn { child: log.db.clone(), feed_key, reservation: order.reservation, decision: order.decision };
        match log.heads.retire_unborn(retirement.clone()).await.map_err(rtdb_log::write_error)? {
            RetireUnbornOutcome::RetiredUnborn(receipt) if receipt == retirement.receipt() => {
                Ok(RetireOutcome::Unborn(receipt.bytes()))
            }
            RetireUnbornOutcome::RetiredUnborn(_) => Err(fork_conflict()),
            RetireUnbornOutcome::Occupied(record) => {
                if record.db != log.db || record.feed_key != retirement.feed_key {
                    return Err(fork_conflict());
                }
                Ok(RetireOutcome::Occupied)
            }
        }
    }

    /// The declared-loss wait, from the keepers' required limits (never 0 ms).
    pub fn quiet_window(&self) -> Result<QuietWindow> { QuietWindow::from_limits(self.own.limits) }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use logkeeper_contract::{ColdImage, PoolId, RootBasis};

    use super::*;
    use crate::standing::{SuspensionCut, SuspensionId};

    fn suspended() -> Standing {
        let id = SuspensionId { database_id: uuid::Uuid::from_u128(1), writer_epoch: 4, retry_key: b"k".to_vec() };
        let cut = SuspensionCut { head_position: 9, head_version: 5, time_micros: None, frame_digest: None };
        Standing::default()
            .step(crate::standing::StandingEvent::BeginSuspend { identity: id.clone(), cut })
            .and_then(|suspending| suspending.step(crate::standing::StandingEvent::CompleteSuspend { identity: id, cut }))
            .unwrap()
    }

    fn annexed(value: Head, standing: &Standing) -> Versioned<Head> {
        let annex = rtdb_log::head_annex::HeadAnnex { control: standing.encode().unwrap(), ..Default::default() };
        Versioned { version: HeadVersion(7), value, annex: annex.encode() }
    }

    fn cold(through: u64) -> Head {
        Head::Cold(ColdImage {
            root: Bytes::from_static(b"root"),
            cut: logkeeper_contract::Cut { through: Lsn(through), chain: [0; 32], last_masking: Lsn(0) },
            basis: RootBasis::Empty,
        })
    }

    fn ended(cause: EndCause) -> Head {
        Head::End {
            end: Lsn(12),
            root: None,
            chain: [0; 32],
            basis: RootBasis::Empty,
            cause,
            last_masking: Lsn(0),
        }
    }

    #[test]
    fn a_live_head_answers_the_standing_its_annex_control_section_carries() {
        let standing = suspended();
        assert_eq!(standing_of(&annexed(cold(9), &standing), None).unwrap(), standing);
        assert_eq!(standing_of(&annexed(cold(9), &Standing::default()), None).unwrap(), Standing::default());
    }

    #[test]
    fn an_end_head_answers_the_decision_its_cause_records_whatever_its_annex_carries() {
        let live = suspended();
        let dropped = annexed(ended(EndCause::Terminal { last: None, memo: Bytes::new() }), &live);
        assert_eq!(standing_of(&dropped, None).unwrap(), Standing::Ended(TerminalDecision::Dropped { end_position: 12 }));

        let pool = PoolId::new("p2").unwrap();
        let moved = annexed(ended(EndCause::Moved { to: log_address::successor_ref(pool, uuid::Uuid::from_u128(3)) }), &live);
        assert_eq!(
            standing_of(&moved, None).unwrap(),
            Standing::Ended(TerminalDecision::Moved { to_pool: "p2".into(), end_position: 12 })
        );

        let memo = TerminalMemo { successor: uuid::Uuid::from_u128(8), capture_digest: [6; 32] }.encode().into_bytes();
        let sealed = annexed(ended(EndCause::Terminal { last: None, memo }), &live);
        assert_eq!(standing_of(&sealed, None).unwrap_err().code, TERMINAL_EVIDENCE_UNSETTLED);
        assert_eq!(
            standing_of(&sealed, Some([4; 32])).unwrap(),
            Standing::Ended(TerminalDecision::Sealed {
                successor: uuid::Uuid::from_u128(8),
                capture_digest: [6; 32],
                end_position: 12,
                evidence_digest: [4; 32],
            })
        );
    }

    #[test]
    fn a_parked_end_seals_the_decision_at_its_recorded_through_and_refuses_another_end() {
        let db = Db(uuid::Uuid::from_u128(5));
        assert_eq!(
            ending_for(db, &TerminalDecision::Dropped { end_position: 9 }, Lsn(9)).unwrap(),
            Next::End(Ending::Terminal { expected_end: Lsn(9), memo: Bytes::new() })
        );
        let Next::End(Ending::Terminal { memo, .. }) = ending_for(
            db,
            &TerminalDecision::Sealed { successor: uuid::Uuid::from_u128(8), capture_digest: [6; 32], end_position: 9, evidence_digest: [4; 32] },
            Lsn(9),
        )
        .unwrap() else {
            panic!("a terminal seal ends Terminal");
        };
        assert_eq!(TerminalMemo::decode(&memo), Some(TerminalMemo { successor: uuid::Uuid::from_u128(8), capture_digest: [6; 32] }));
        let Next::End(Ending::Moved { to, checkpoint: None }) =
            ending_for(db, &TerminalDecision::Moved { to_pool: "p2".into(), end_position: 9 }, Lsn(9)).unwrap()
        else {
            panic!("a pool move ends Moved from Cold with no checkpoint");
        };
        assert_eq!(log_address::successor(&to).1, db.0);

        assert_eq!(ending_for(db, &TerminalDecision::Dropped { end_position: 8 }, Lsn(9)).unwrap_err().code, HEAD_MOVED);
        assert_eq!(
            ending_for(db, &TerminalDecision::Lost { successor: uuid::Uuid::from_u128(2), end_position: 9 }, Lsn(9)).unwrap_err().code,
            LOSS_EVIDENCE_REQUIRED
        );
    }
}
