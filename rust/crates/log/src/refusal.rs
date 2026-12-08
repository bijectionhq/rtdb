//! Logkeeper's refusals, and the outcome of its writes, as the anomalies the control plane reports.

use logkeeper_contract::{EndCause, Head, Refusal, WriteError};
use crate::DatabaseLog;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

/// The code of a head whose fence certificate or root basis does not admit the end and chain it records.
pub const FENCE_CERTIFICATE: &str = "rtdb/fence-certificate";

/// The code of a park whose root and the log's recovered end disagree: the park retries over a fresh root.
pub const ROOT_UNSETTLED: &str = "rtdb.multi/root-unsettled";

/// The code of a write whose outcome Logkeeper could not settle: it may or may not have taken effect.
pub const LOG_UNKNOWN: &str = "rtdb.multi/log-unknown";

pub fn fence_refused() -> Anomaly {
    Anomaly::fault(FENCE_CERTIFICATE, "A head's root basis does not admit the end and chain it records")
}

/// A definite refusal: the call changed nothing it was asked to change.
pub fn log_error(error: Refusal) -> Anomaly {
    if matches!(&error, Refusal::Ended { current }
        if matches!(current.value, Head::End { cause: EndCause::Split { .. }, .. }))
    {
        return Anomaly::ended();
    }
    if let Refusal::InvalidFence | Refusal::InvalidBasis = &error {
        return fence_refused();
    }
    if let Refusal::TailBeyondRoot { .. } | Refusal::RootBeyondTail { .. } = &error {
        return Anomaly::new(AnomalyCategory::Busy, ROOT_UNSETTLED, format!("{error:?}; the park retries"));
    }
    let category = match &error {
        Refusal::HeadMoved { .. } | Refusal::Exists | Refusal::RetireUnbornConflict | Refusal::Gap { .. } | Refusal::StaleRoot { .. } | Refusal::NotFenced
        | Refusal::Needed { .. } | Refusal::NotLost | Refusal::EndMismatch { .. } => AnomalyCategory::Conflict,
        Refusal::TailBeyondRoot { .. } | Refusal::RootBeyondTail { .. } | Refusal::Busy | Refusal::Full => AnomalyCategory::Busy,
        Refusal::NotFound | Refusal::RetiredUnborn { .. } | Refusal::Ended { .. } | Refusal::Trimmed { .. } | Refusal::Punctured | Refusal::CursorExpired { .. } => AnomalyCategory::NotFound,
        Refusal::NotWriter | Refusal::NotSilent { .. } | Refusal::NotInScope | Refusal::Fenced | Refusal::Expired => {
            AnomalyCategory::Forbidden
        }
        Refusal::UnprovenLoss | Refusal::TooLarge { .. } | Refusal::MemoTooLarge { .. } => AnomalyCategory::Incorrect,
        Refusal::FormatUnsupported | Refusal::Corrupted | Refusal::ChainMismatch { .. } | Refusal::InvalidFence
        | Refusal::InvalidBasis | Refusal::ForkParent | Refusal::Exhausted | Refusal::Equivocated { .. } => AnomalyCategory::Fault,
        Refusal::Unreachable | Refusal::Uncommitted { .. } | Refusal::RootUnavailable => AnomalyCategory::Unavailable,
    };
    Anomaly::new(category, "rtdb.multi/log", format!("{error:?}"))
}

/// A write's failure: a definite refusal as [`log_error`] maps it, or an outcome nobody settled, which the caller resolves
/// by re-reading the head (a seal, create or adopt) or by its writer's reseal (an append) before it acts again.
pub fn write_error(error: WriteError) -> Anomaly {
    match error {
        WriteError::Definite(refusal) => log_error(refusal),
        WriteError::Unknown(unknown) => Anomaly::new(AnomalyCategory::Unavailable, LOG_UNKNOWN,
            format!("The log may or may not have applied the write ({:?})", unknown.cause)),
    }
}

/// Checks a head value read from a register before anything acts on it: following its `successor`, adopting it,
/// answering `Gone` or `Elsewhere` from it, waking, restoring, reading or forking from it, a timer settling on it. The
/// register's compare-and-set cannot inspect values (the TLA+ round-2 reader rule), so every reader checks the
/// `RootBasis` a `Cold` or `End` carries rather than trust whoever wrote it: [`DatabaseLog::check_head`], under the cell
/// CA's verifier. Refuses [`FENCE_CERTIFICATE`] when:
/// - the basis does not admit the position and chain the head records: a fence certificate whose replies are not from
///   distinct members of the sealed segment under keeper identities the cell CA issued, a quorum's certificate on a
///   declared loss or a minority's anywhere else, a re-root whose leaves do not fold the previous chain to this one, or
///   an `Empty` basis off position zero. A head stripped of its basis has none of these to show;
/// - an `End`'s cause is `Lost` and its basis is not a declared loss's, or the other way round.
///
/// A `Hot` value passes: keepers and the genesis walk check its genesis.
pub fn checked_head(log: &DatabaseLog, head: &Head) -> Result<()> {
    log.check_head(head).map_err(|_| fence_refused())
}

pub fn no_writer() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/no-writer",
        "This node has no active writer epoch",
    ).with_kind(rtdb_value::error::Kind::Route(rtdb_value::error::RouteRefusal::NoWriter))
}

/// A log refusal as the anomaly a caller of the writer's entry points sees.
pub fn log_anomaly(error: Refusal) -> Anomaly {
    match error {
        Refusal::HeadMoved { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/head-moved",
            "The head moved since it was read"),
        Refusal::TailBeyondRoot { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/tail-beyond-root",
            "The log recovered records past the root"),
        Refusal::RootBeyondTail { .. } => Anomaly::fault("rtdb/root-beyond-tail", "A root claims positions the log does not hold"),
        Refusal::StaleRoot { .. } => Anomaly::fault("rtdb/stale-root", "A re-root does not move past the parked root"),
        Refusal::ChainMismatch { .. } => Anomaly::fault("rtdb/chain-mismatch",
            "A park names a log chain digest other than the one its fence recovered"),
        Refusal::EndMismatch { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/end-mismatch",
            "The log recovered an end other than the one the terminal seal expected"),
        Refusal::InvalidFence | Refusal::InvalidBasis => Anomaly::fault(FENCE_CERTIFICATE,
            "A fence certificate or root basis does not admit the recorded end and chain"),
        Refusal::ForkParent => Anomaly::fault(FENCE_CERTIFICATE, "The child's `RootBasis::Fork` does not match the parent root"),
        Refusal::RootUnavailable => Anomaly::new(AnomalyCategory::Unavailable, "rtdb/log-unavailable",
            "The fork's parent root could not be read"),
        Refusal::NotLost => Anomaly::new(AnomalyCategory::Conflict, "rtdb/not-lost",
            "A quorum of the segment answered its fence: nothing is lost, so seal or fail over instead"),
        Refusal::Fenced | Refusal::Expired | Refusal::NotWriter | Refusal::NotSilent { .. } => no_writer(),
        Refusal::NotInScope => Anomaly::fault("rtdb/log-scope", "The log refused this node's certificate for the database's cell and pool"),
        Refusal::UnprovenLoss => Anomaly::incorrect("rtdb/unproven-loss", "A declared loss needs evidence naming a lost quorum"),
        Refusal::Ended { current } if matches!(current.value, Head::End { cause: EndCause::Split { .. }, .. }) => Anomaly::ended(),
        Refusal::Ended { .. } => Anomaly::gone("The database has ended"),
        Refusal::RetiredUnborn { .. } => Anomaly::gone("The database reservation was permanently retired before birth"),
        Refusal::RetireUnbornConflict => Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/fork-disposition", "A different retirement occupies the reserved head"),
        Refusal::NotFound => Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-database", "The database has no head"),
        Refusal::Exists => Anomaly::new(AnomalyCategory::Conflict, "rtdb/database-exists", "The database already has a head"),
        Refusal::Busy => Anomaly::new(AnomalyCategory::Busy, "rtdb/log-busy", "The log is throttling"),
        Refusal::Equivocated { .. } => Anomaly::fault(crate::WRITER_EQUIVOCATED,
            "An append's seal equivocates with one the keepers hold under the writer's key"),
        Refusal::FormatUnsupported | Refusal::Corrupted | Refusal::Exhausted => {
            Anomaly::fault("rtdb/log-format", "The log served a value this build cannot read")
        }
        Refusal::NotFenced | Refusal::Needed { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/segment-needed",
            "The database still needs the segment"),
        Refusal::Trimmed { .. } => Anomaly::incorrect(rtdb_value::error::HISTORY_WINDOW,
            "The read is below what the log retains; its records are in the root a trim was covered by"),
        Refusal::CursorExpired { .. } => Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired",
            "The log feed cursor is below the retained floor"),
        memo @ Refusal::MemoTooLarge { .. } => crate::log_error(memo),
        Refusal::Gap { .. } | Refusal::Full | Refusal::Punctured | Refusal::TooLarge { .. } | Refusal::Unreachable
        | Refusal::Uncommitted { .. } => {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb/log-unavailable", "The log did not answer")
        }
    }
}

/// A log write's failure as the anomaly a caller of the writer's entry points sees: a definite refusal as
/// [`log_anomaly`] maps it, and an outcome nobody settled as [`LOG_UNKNOWN`], which the caller settles by re-reading
/// the head before it acts on the write.
pub fn write_anomaly(error: WriteError) -> Anomaly {
    match error {
        WriteError::Definite(refusal) => log_anomaly(refusal),
        WriteError::Unknown(unknown) => Anomaly::new(AnomalyCategory::Unavailable, LOG_UNKNOWN,
            format!("The log may or may not have applied the write ({:?})", unknown.cause)),
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{BatchSeal, Lsn, Signature, UnknownCause};

    use super::*;
    use crate::segment_log::SegmentLogError;

    #[test]
    fn an_oversized_terminal_memo_is_a_definite_size_error() {
        let max = logkeeper_contract::MAX_TERMINAL_MEMO;
        let refusal = Refusal::MemoTooLarge { len: max + 1 };
        assert_eq!(
            write_error(WriteError::Definite(refusal.clone())).category(),
            AnomalyCategory::Incorrect,
        );
        assert_eq!(
            crate::segment_log::write_error(WriteError::Definite(refusal)),
            crate::segment_log::SegmentLogError::TooLarge { max },
        );
    }

    #[test]
    fn a_log_feed_cursor_below_its_floor_is_expired() {
        use logkeeper_contract::{AdvanceStream, CellId, FeedKeyRange, KeeperId, OwnerCursor, PoolId, Scope};
        let refusal = Refusal::CursorExpired { floor: OwnerCursor {
            generation: 1, owner: KeeperId(1), seq: 42, stream: AdvanceStream {
                birth: 1,
                range: FeedKeyRange::default(),
                scope: Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() },
            },
        } };
        let anomaly = log_anomaly(refusal);
        assert_eq!((anomaly.category(), anomaly.code.as_ref()), (AnomalyCategory::NotFound, "rtdb/cursor-expired"));
    }

    fn seal(last: u64, previous_last: u64) -> BatchSeal {
        BatchSeal {
            plain_root: [0; 32],
            last: Lsn(last),
            previous_last: Lsn(previous_last),
            previous: [1; 32],
            chain: [2; 32],
            commit: Lsn(last),
            signature: Signature([3; 64]),
        }
    }

    #[test]
    fn both_forms_of_an_equivocated_append_carry_both_seals_and_leave_the_outcome_unknown() {
        let (held, sent) = (seal(3, 2), seal(3, 1));
        let definite = WriteError::Definite(Refusal::Equivocated { held: Some(Box::new(held)), sent: Box::new(sent) });
        let unknown = WriteError::unknown(UnknownCause::Equivocated { held: None, sent: Box::new(sent) });
        assert_eq!(crate::segment_log::write_error(definite), SegmentLogError::Equivocated { held: Some(held), sent });
        let equivocated = crate::segment_log::write_error(unknown);
        assert_eq!(equivocated, SegmentLogError::Equivocated { held: None, sent }, "not an unavailable log, nor nothing appended");
        let anomaly = crate::segment_log::segment_log_error(equivocated);
        assert_eq!((anomaly.category(), anomaly.code.as_ref()), (AnomalyCategory::Interrupted, crate::WRITER_EQUIVOCATED));
    }

    #[test]
    fn an_unknown_write_is_never_reported_as_a_definite_refusal() {
        for cause in [UnknownCause::Append, UnknownCause::Register, UnknownCause::Keepers] {
            let anomaly = write_error(WriteError::unknown(cause));
            assert_eq!((anomaly.category(), anomaly.code.as_ref()), (AnomalyCategory::Unavailable, LOG_UNKNOWN));
        }
        assert_eq!(write_error(WriteError::Definite(Refusal::Fenced)).category(), AnomalyCategory::Forbidden);
        assert_eq!(crate::segment_log::write_error(WriteError::Definite(Refusal::Corrupted)), crate::segment_log::SegmentLogError::Corrupted);
        assert_eq!(log_error(Refusal::Unreachable).category(), AnomalyCategory::Unavailable);
        assert_eq!(log_error(Refusal::InvalidFence).code, FENCE_CERTIFICATE);
    }
}
