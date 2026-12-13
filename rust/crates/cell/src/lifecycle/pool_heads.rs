//! The head-register half of the node's [`HeadAuthority`](super::acts::HeadAuthority) over
//! [`PoolLog`] (Pass C §3.1, §3.2, Amendment 8).
//!
//! [`PoolHeads`] owns every act on `head/<domain>/<hh>/<db>` that needs no seated writer: reading the
//! committed [`Standing`], the versioned CAS of `Standing` in the head annex's control section, the
//! `End` seal of a parked (`Cold`) head, reading the `Live` standing carried by a rehome, the retirement of an unborn fork child, and the declared-loss quiet window. The writer-bound half (seat, park of a `Hot` head,
//! restore, declared loss, births and derivation over a seated writer) composes with it in the node's
//! `HeadAuthority`.
//!
//! `Standing` is the annex's control section on a `Live` head. An `End` head is final: Logkeeper
//! carries the annex forward through the seal and refuses every later annex write, so the head's
//! own [`EndCause`] is the authority for [`Standing::Ended`] and `terminal_standing` derives the
//! [`TerminalDecision`] from it. A `seal_terminal` decision's evidence digest is the digest of the
//! create-only [`TerminalSealEvidenceRecord`](crate::records::TerminalSealEvidenceRecord) written
//! before the `End` that references it.

use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::{
    DbId, DbRef, EndCause, Ending, FeedKey, Head, HeadVersion, Lsn, Next, Refusal, RetireUnborn,
    RetireUnbornOutcome, Sealed, Versioned, WriteError,
};
use rtdb_log::terminal_memo::TerminalMemo;
use rtdb_log::terminal_register::{TerminalCause, TerminalDecision as RecordedTerminalDecision};
use rtdb_log::{DatabaseLog, PoolLog, log_error};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::coord::TerminalCut;
use rtdb_value::error::{Anomaly, HEAD_MOVED, Result};

use super::acts::SealOutcome;
use crate::PoolLogs;
use crate::decide::{AfterUnknown, QuietWindow, after_unknown_seal};
use crate::records::{ControlRecords, ForkDiscard};
use crate::standing::{Standing, TerminalDecision};

/// How many times a seal whose outcome is unknown is sent again from a head that did not move.
const SEAL_ATTEMPTS: usize = 3;

/// One committed head as the control plane reads it.
#[derive(Clone, Debug)]
pub struct Committed {
    pub head: Versioned<Head>,
    pub writer_epoch: u64,
    pub time_micros: Option<i64>,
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
fn terminal_standing(head: &Versioned<Head>, sealed_evidence: Option<[u8; 32]>) -> Result<Standing> {
    let Head::End { end, cause, .. } = &head.value else { return Err(log_error(Refusal::InvalidBasis)); };
    let end_position = end.0;
    let decision = match cause {
        EndCause::Lost { successor: Some((_, successor)) } => {
            TerminalDecision::Lost { successor: uuid::Uuid::from_u128(successor.0), end_position }
        }
        EndCause::Lost { successor: None } => {
            return Err(Anomaly::from_code(crate::errors::STANDING_STEP, "A declared loss ended with no successor"));
        }
        EndCause::Terminal { memo, .. } if memo.is_empty() => TerminalDecision::Dropped { end_position },
        EndCause::Terminal { memo, .. } => {
            let Some(TerminalMemo { successor, capture_digest }) = TerminalMemo::decode(memo) else {
                return Err(Anomaly::from_code(rtdb_store::errors::FORMAT_UNSUPPORTED, "Unknown terminal memo layout"));
            };
            let evidence_digest = sealed_evidence.ok_or_else(|| {
                Anomaly::from_code(crate::errors::TERMINAL_EVIDENCE_UNSETTLED, "The terminal decision's evidence is not readable yet; retry")
            })?;
            TerminalDecision::Sealed { successor, capture_digest, end_position, evidence_digest }
        }
        EndCause::Split { successors } => {
            let evidence_digest = sealed_evidence.ok_or_else(|| {
                Anomaly::from_code(crate::errors::TERMINAL_EVIDENCE_UNSETTLED, "The split terminal decision's evidence is not readable yet; retry")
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
        TerminalDecision::Moved { .. } => return Err(log_error(Refusal::InvalidBasis)),
        TerminalDecision::Lost { .. } => {
            return Err(Anomaly::from_code(crate::errors::LOSS_EVIDENCE_REQUIRED, format!("{db}: a declared loss seals only a Hot head, over operator evidence of a lost quorum")));
        }
        TerminalDecision::Split { .. } => {
            return Err(Anomaly::from_code(crate::errors::SEAL_TERMINAL_SPLIT, format!("{db}: a split ending requires resolving each child's pool via PoolHeads")));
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
    Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}'s head moved: {detail}"))
}

fn fork_conflict() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::FORK_DISPOSITION, "The disposal names another fork reservation")
}

fn not_parked(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{db} is not parked; its writer parks it before it ends"))
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PreparedTerminal {
    predecessor: u64,
    evidence: crate::records::TerminalSealEvidenceRecord,
}

fn terminal_unsettled() -> Anomaly {
    Anomaly::from_code(crate::errors::TERMINAL_EVIDENCE_UNSETTLED, "The keeper head's selected terminal envelope is unavailable")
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
        let standing = if observed.head.pool != log.db.pool {
            Standing::Ended(TerminalDecision::Moved {
                to_pool: observed.head.pool.name.as_str().to_owned(),
                end_position: observed.head.value.recorded().0,
            })
        } else if matches!(&observed.head.value, Head::End { .. }) {
            terminal_standing(&observed.head, self.sealed_evidence(db, &observed.head).await?)?
        } else {
            Standing::read_live(&log, &observed.head).await?
        };
        Ok(Some(Committed { head: observed.head, writer_epoch: observed.writer_epoch, time_micros: observed.cut.time_micros, standing }))
    }

    async fn sealed_evidence(&self, db: Db, head: &Versioned<Head>) -> Result<Option<[u8; 32]>> {
        let needs_evidence = matches!(
            &head.value,
            Head::End { cause: EndCause::Terminal { memo, .. }, .. } if !memo.is_empty()
        ) || matches!(&head.value, Head::End { cause: EndCause::Split { .. }, .. });
        if !needs_evidence {
            return Ok(None);
        }
        let log = self.log(db);
        let registers = log.scoped_heads.as_ref().ok_or_else(terminal_unsettled)?;
        let envelope = registers.read_control_record(&log.db, &head.annex, rtdb_log::head_annex::ControlKind::Terminal)
            .await.map_err(|_| terminal_unsettled())?;
        let prepared: PreparedTerminal = serde_json::from_slice(&envelope).map_err(|_| terminal_unsettled())?;
        if prepared.predecessor.checked_add(1) != Some(head.version.0) { return Err(terminal_unsettled()); }
        let evidence = prepared.evidence;
        let cause = if evidence.is_split() {
            TerminalCause::Split { children: evidence.split_children.clone(), source: evidence.split_source }
        } else {
            TerminalCause::Successor(Db(evidence.successor))
        };
        let recorded = RecordedTerminalDecision {
            cause,
            expected: TerminalCut { position: evidence.cut_position, time_micros: evidence.cut_time_micros },
            capture_digest: evidence.capture_digest,
            retain_for: evidence.retain_for,
        };
        if evidence.database != db || !recorded.matches_head(&head.value) {
            return Err(Anomaly::from_code(crate::errors::TERMINAL_EVIDENCE_UNSETTLED,
                "The versioned terminal evidence disagrees with the committed End"));
        }
        Ok(Some(evidence.digest()))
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
            return Err(Anomaly::from_code(crate::errors::STANDING_STATE, format!("{db} has ended")));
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
                Err(Anomaly::from_code(crate::errors::STANDING_STATE, format!("{db} has ended otherwise")))
            };
        }
        if committed.version() != expected_version {
            return Err(head_moved(db, format!("expected version {expected_version}, found {}", committed.version())));
        }
        if !matches!(committed.head.value, Head::Cold(..)) {
            return Err(not_parked(db));
        }
        let next = self.ending_for_decision(db, decision, committed.head.value.recorded()).await?;
        let envelope = match decision {
            TerminalDecision::Sealed { evidence_digest, .. } | TerminalDecision::Split { evidence_digest, .. } => {
                let predecessor = committed.version();
                let key = self.records.terminal_evidence_key(&self.cell, db, predecessor)?;
                let evidence = self.records.terminal_evidence().read(&key).await?.map(|record| record.value)
                    .filter(|record| record.database == db && record.digest() == *evidence_digest)
                    .ok_or_else(terminal_unsettled)?;
                let envelope = serde_json::to_vec(&PreparedTerminal { predecessor, evidence })
                    .map_err(|error| Anomaly::from_code(rtdb_store::errors::CODEC, error.to_string()))?;
                Some(Bytes::from(envelope))
            }
            TerminalDecision::Dropped { .. } => None,
            TerminalDecision::Moved { .. } | TerminalDecision::Lost { .. } => return Err(log_error(Refusal::InvalidBasis)),
        };
        let ended = self.seal(db, committed.head.version, next, envelope).await?;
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
            let pool = self.records.log_pool(&pool_name).await?;
            if pool.domain != log.db.pool.domain { return Err(log_error(Refusal::InvalidBasis)); }
            let successor = DbRef { cell: log.db.cell.clone(), pool, db: DbId(child.as_u128()) };
            successors.push((successor, *filter_digest));
        }
        Ok(Next::End(Ending::Split { expected_end: through, successors }))
    }

    /// Seals `db` from `expected` to `next`. A seal Logkeeper could not settle is never answered as a
    /// refusal (API-v1 §5.3): the head is read again; a head still at `expected` is sealed again, an
    /// ending the head records is the seal landed, and any other move answers `HeadMoved`.
    async fn seal(&self, db: Db, expected: HeadVersion, next: Next, envelope: Option<Bytes>) -> Result<Versioned<Head>> {
        let log = self.log(db);
        let exact = envelope.is_some();
        for _ in 0..SEAL_ATTEMPTS {
            let result = match &envelope {
                Some(envelope) => log.seal_terminal_at(expected, next.clone(), envelope.clone()).await,
                None => log.seal(expected, next.clone()).await,
            };
            match result {
                Ok(Sealed::Settled(head)) => return Ok(head),
                Ok(Sealed::Hot { .. }) => {
                    return Err(Anomaly::from_code(crate::errors::SEAL, "An End seal installed a Hot head"));
                }
                Err(WriteError::Definite(Refusal::HeadMoved { .. })) if exact => {
                    return Err(head_moved(db, "the terminal predecessor no longer admits the End"));
                }
                Err(WriteError::Definite(refusal)) => return Err(log_error(refusal)),
                Err(WriteError::Unknown(unknown)) => {
                    let observed = log.observe_head().await.map_err(log_error)?;
                    rtdb_log::checked_head(&log, &observed.head.value)?;
                    let attempted = if !exact && observed.last_seal <= expected { observed.head.version } else { expected };
                    match after_unknown_seal(&next, attempted, &observed.head) {
                        AfterUnknown::Retry => {
                            tracing::debug!(target: "rtdb_multi::cell", %db, cause = ?unknown.cause,
                                "A seal's outcome was unknown and the head did not move; sealing again");
                        }
                        AfterUnknown::Landed if !exact => return Ok(observed.head),
                        AfterUnknown::Landed if expected.0.checked_add(1) == Some(observed.head.version.0) => {
                            let scope = log.scoped_heads.as_ref().ok_or_else(terminal_unsettled)?;
                            let selected = scope.read_control_record(&log.db, &observed.head.annex, rtdb_log::head_annex::ControlKind::Terminal)
                                .await.map_err(|_| terminal_unsettled())?;
                            if envelope.as_ref() == Some(&selected) { return Ok(observed.head); }
                            return Err(head_moved(db, "another terminal envelope won"));
                        }
                        AfterUnknown::Landed | AfterUnknown::Moved => return Err(head_moved(db, "another seal won")),
                    }
                }
            }
        }
        Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN,
            format!("{db}: the log could not settle a seal's outcome; retry")))
    }

    /// Reads the single slot for an admitted move, including a retry after the CAS installed this pool.
    pub async fn moved_standing(&self, db: Db, from_pool: &Pool) -> Result<(u64, u64, Standing)> {
        let from = self.pools.of(from_pool).await?.scope.pool;
        let log = self.log(db);
        let observed = log.observe_head().await.map_err(log_error)?;
        let head = observed.head;
        if head.pool != from && head.pool != log.db.pool {
            return Err(head_moved(db, format!("the head is in {}", head.pool.name)));
        }
        if head.pool == from && !matches!(head.value, Head::Cold(_)) {
            return Err(not_parked(db));
        }
        rtdb_log::checked_head(&log, &head.value)?;
        let source_version = if head.pool == from {
            head.version.0
        } else {
            // A retry after the move uses the version of that CAS for the carried suspension cut.
            observed.last_seal.0.checked_sub(1).ok_or_else(|| log_error(Refusal::Corrupted))?
        };
        Ok((source_version, head.value.recorded().0, Standing::read_live(&log, &head).await?))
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
                if !record.db.same_database(&log.db) || record.feed_key != retirement.feed_key {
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
    use logkeeper_contract::{ColdImage, RootBasis};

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
        let mut annex = rtdb_log::head_annex::HeadAnnex::default();
        annex.control = standing.encode().unwrap();
        Versioned { version: HeadVersion(7), value, pool: logkeeper_testkit::test_pool("p1"), annex: annex.encode() }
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
        for standing in [standing, Standing::default()] {
            let head = annexed(cold(9), &standing);
            let annex = rtdb_log::head_annex::HeadAnnex::decode(&head.annex).unwrap();
            assert_eq!(Standing::decode(&annex.control).unwrap(), standing);
        }
    }

    #[test]
    fn an_end_head_answers_the_decision_its_cause_records_whatever_its_annex_carries() {
        let live = suspended();
        let dropped = annexed(ended(EndCause::Terminal { last: None, memo: Bytes::new() }), &live);
        assert_eq!(terminal_standing(&dropped, None).unwrap(), Standing::Ended(TerminalDecision::Dropped { end_position: 12 }));

        let memo = TerminalMemo { successor: uuid::Uuid::from_u128(8), capture_digest: [6; 32] }.encode().into_bytes();
        let sealed = annexed(ended(EndCause::Terminal { last: None, memo }), &live);
        assert_eq!(terminal_standing(&sealed, None).unwrap_err().code, crate::errors::TERMINAL_EVIDENCE_UNSETTLED);
        assert_eq!(
            terminal_standing(&sealed, Some([4; 32])).unwrap(),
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
        assert!(ending_for(db, &TerminalDecision::Moved { to_pool: "p2".into(), end_position: 9 }, Lsn(9)).is_err());

        assert_eq!(ending_for(db, &TerminalDecision::Dropped { end_position: 8 }, Lsn(9)).unwrap_err().code.name, HEAD_MOVED);
        assert_eq!(
            ending_for(db, &TerminalDecision::Lost { successor: uuid::Uuid::from_u128(2), end_position: 9 }, Lsn(9)).unwrap_err().code,
            crate::errors::LOSS_EVIDENCE_REQUIRED
        );
    }
}
