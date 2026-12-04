//! Logkeeper's refusals, and the outcome of its writes, as the anomalies the control plane reports.

use logkeeper_contract::{Refusal, WriteError};
use rtdb_types::{Anomaly, AnomalyCategory};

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
    if let Refusal::InvalidFence | Refusal::InvalidBasis = &error {
        return fence_refused();
    }
    if let Refusal::TailBeyondRoot { .. } | Refusal::RootBeyondTail { .. } = &error {
        return Anomaly::new(AnomalyCategory::Busy, ROOT_UNSETTLED, format!("{error:?}; the park retries"));
    }
    let category = match &error {
        Refusal::HeadMoved { .. } | Refusal::Exists | Refusal::Gap { .. } | Refusal::StaleRoot { .. } | Refusal::NotFenced
        | Refusal::Needed { .. } | Refusal::NotLost | Refusal::EndMismatch { .. } => AnomalyCategory::Conflict,
        Refusal::TailBeyondRoot { .. } | Refusal::RootBeyondTail { .. } | Refusal::Busy | Refusal::Full => AnomalyCategory::Busy,
        Refusal::NotFound | Refusal::Ended { .. } | Refusal::Trimmed { .. } | Refusal::Punctured => AnomalyCategory::NotFound,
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

#[cfg(test)]
mod tests {
    use logkeeper_contract::{BatchSeal, Lsn, Signature, UnknownCause};

    use super::*;
    use crate::db_log::DbLogError;

    #[test]
    fn an_oversized_terminal_memo_is_a_definite_size_error() {
        let max = logkeeper_contract::MAX_TERMINAL_MEMO;
        let refusal = Refusal::MemoTooLarge { len: max + 1 };
        assert_eq!(
            write_error(WriteError::Definite(refusal.clone())).category,
            AnomalyCategory::Incorrect,
        );
        assert_eq!(
            crate::db_log::write_error(WriteError::Definite(refusal)),
            crate::db_log::DbLogError::TooLarge { max },
        );
    }

    fn seal(last: u64, previous_last: u64) -> BatchSeal {
        BatchSeal {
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
        assert_eq!(crate::db_log::write_error(definite), DbLogError::Equivocated { held: Some(held), sent });
        let equivocated = crate::db_log::write_error(unknown);
        assert_eq!(equivocated, DbLogError::Equivocated { held: None, sent }, "not an unavailable log, nor nothing appended");
        let anomaly = crate::db_log::db_log_error(equivocated);
        assert_eq!((anomaly.category, anomaly.code.as_ref()), (AnomalyCategory::Interrupted, crate::WRITER_EQUIVOCATED));
    }

    #[test]
    fn an_unknown_write_is_never_reported_as_a_definite_refusal() {
        for cause in [UnknownCause::Append, UnknownCause::Register, UnknownCause::Keepers] {
            let anomaly = write_error(WriteError::unknown(cause));
            assert_eq!((anomaly.category, anomaly.code.as_ref()), (AnomalyCategory::Unavailable, LOG_UNKNOWN));
        }
        assert_eq!(write_error(WriteError::Definite(Refusal::Fenced)).category, AnomalyCategory::Forbidden);
        assert_eq!(crate::db_log::write_error(WriteError::Definite(Refusal::Corrupted)), crate::db_log::DbLogError::Corrupted);
        assert_eq!(log_error(Refusal::Unreachable).category, AnomalyCategory::Unavailable);
        assert_eq!(log_error(Refusal::InvalidFence).code, FENCE_CERTIFICATE);
    }
}
